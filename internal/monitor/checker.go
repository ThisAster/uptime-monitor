package monitor

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ParseURL normalizes an HTTP URL and rejects credentials and non-public literals.
// DNS answers are validated later, at connection time, to prevent rebinding.
func ParseURL(raw string) (*url.URL, error) {
	if len(raw) > 2048 {
		return nil, ErrInvalidURL
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return nil, ErrInvalidURL
	}
	u.Scheme = strings.ToLower(u.Scheme)
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, ErrInvalidURL
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" || strings.ContainsAny(host, "%\\") {
		return nil, ErrInvalidURL
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if !publicIP(ip) {
			return nil, ErrInvalidURL
		}
	} else {
		if !strings.Contains(host, ".") || strings.HasSuffix(host, ".localhost") || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
			return nil, ErrInvalidURL
		}
		for _, c := range host {
			valid := c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '.'
			if !valid {
				return nil, ErrInvalidURL
			}
		}
	}
	port := u.Port()
	if strings.HasSuffix(u.Host, ":") {
		return nil, ErrInvalidURL
	}
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, ErrInvalidURL
		}
	}
	if u.Scheme == "http" && port == "80" || u.Scheme == "https" && port == "443" {
		port = ""
	}
	u.Host = host
	if strings.Contains(host, ":") {
		u.Host = "[" + host + "]"
	}
	if port != "" {
		u.Host = net.JoinHostPort(host, port)
	}
	if u.Path == "" {
		u.Path = "/"
	}
	if len(u.String()) > 2048 {
		return nil, ErrInvalidURL
	}
	return u, nil
}

var blockedNetworks = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	// Restrict IPv6 to global unicast; this also excludes NAT64 and local aliases.
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	for _, prefix := range blockedNetworks {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

type lookupFunc func(context.Context, string, string) ([]netip.Addr, error)
type dialFunc func(context.Context, string, string) (net.Conn, error)

func publicDial(lookup lookupFunc, dial dialFunc) dialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		// Bound DNS and all address attempts together, including Transport's
		// speculative connection attempts that may outlive a canceled request.
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, ErrInvalidURL
		}
		ips, err := lookup(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, &net.DNSError{Err: "no addresses", Name: host, IsNotFound: true}
		}
		for _, ip := range ips {
			if !publicIP(ip) {
				return nil, ErrInvalidURL
			}
		}
		var lastErr error
		for _, ip := range ips {
			// Dial the validated IP, preserving the original HTTP Host and TLS name.
			conn, err := dial(ctx, network, net.JoinHostPort(ip.String(), port))
			if err == nil {
				return conn, nil
			}
			lastErr = err
		}
		return nil, lastErr
	}
}

// Checker executes bounded HTTP GET requests against public addresses.
type Checker struct{ client *http.Client }

// NewChecker creates a shared client with connection-time address validation.
func NewChecker() *Checker {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext:  publicDial(net.DefaultResolver.LookupNetIP, dialer.DialContext),
		MaxIdleConns: 100, MaxIdleConnsPerHost: 2, MaxConnsPerHost: 2,
		IdleConnTimeout: 60 * time.Second, TLSHandshakeTimeout: 5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second, MaxResponseHeaderBytes: 32 << 10,
		DisableCompression: true, ForceAttemptHTTP2: true,
	}
	return &Checker{client: &http.Client{Transport: transport, CheckRedirect: checkRedirect}}
}

func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) > 5 {
		return errors.New("too many redirects")
	}
	_, err := ParseURL(req.URL.String())
	return err
}

// Close releases idle connections after workers stop.
func (c *Checker) Close() { c.client.CloseIdleConnections() }

// Check returns network failures as results and parent cancellation as an error.
func (c *Checker) Check(ctx context.Context, m Monitor) (Result, error) {
	started := time.Now()
	r := Result{CheckedAt: started.UTC()}
	u, err := ParseURL(m.URL)
	if err != nil {
		r.ErrorKind = "blocked_address"
		return r, nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, m.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(checkCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("User-Agent", "uptime-monitor/1.0")
	resp, err := c.client.Do(req)
	r.Latency = time.Since(started)
	if ctx.Err() != nil {
		if resp != nil {
			closeBody(resp)
		}
		return Result{}, ctx.Err()
	}
	if err != nil {
		r.ErrorKind = errorKind(err)
		return r, nil
	}
	closeBody(resp)
	r.StatusCode = resp.StatusCode
	r.Success = resp.StatusCode >= m.ExpectedMin && resp.StatusCode <= m.ExpectedMax
	if !r.Success {
		r.ErrorKind = "http_status"
	}
	return r, nil
}

func closeBody(resp *http.Response) {
	// Only response headers are measured. Never download an unbounded body.
	// A close error cannot invalidate headers that have already been received.
	_ = resp.Body.Close()
}

func errorKind(err error) string {
	var dnsErr *net.DNSError
	var netErr net.Error
	var certErr *tls.CertificateVerificationError
	var authorityErr x509.UnknownAuthorityError
	switch {
	case errors.Is(err, ErrInvalidURL):
		return "blocked_address"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.As(err, &dnsErr):
		return "dns"
	case errors.As(err, &certErr), errors.As(err, &authorityErr):
		return "tls"
	default:
		return "network"
	}
}
