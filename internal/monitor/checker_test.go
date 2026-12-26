package monitor

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestParseURL(t *testing.T) {
	tests := []struct{ input, want string }{
		{"https://Example.COM:443", "https://example.com/"},
		{"http://8.8.8.8:8080/health?ready=1", "http://8.8.8.8:8080/health?ready=1"},
		{"http://127.0.0.1/", ""}, {"http://[::1]/", ""}, {"http://[::ffff:127.0.0.1]/", ""},
		{"http://169.254.169.254/latest/meta-data/", ""}, {"http://100.64.0.1/", ""},
		{"http://10.1.1.1/", ""}, {"http://192.168.1.1/", ""}, {"http://172.16.0.1/", ""},
		{"http://localhost/", ""}, {"http://host.internal/", ""}, {"https://name:password@example.com/", ""},
		{"file:///etc/passwd", ""}, {"http://example.com:99999/", ""}, {"http://example.com:/", ""},
		{"https://example.com/#fragment", ""}, {"http://[64:ff9b::a00:1]/", ""},
		{"https://example.com/" + strings.Repeat("я", 400), ""},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			u, err := ParseURL(tt.input)
			if tt.want == "" {
				if !errors.Is(err, ErrInvalidURL) {
					t.Errorf("ParseURL(%q) error = %v, want ErrInvalidURL", tt.input, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseURL(%q) error = %v", tt.input, err)
			}
			if u.String() != tt.want {
				t.Errorf("ParseURL(%q) = %q, want %q", tt.input, u.String(), tt.want)
			}
		})
	}
}

func TestPublicDialRejectsMixedDNSBeforeConnecting(t *testing.T) {
	lookup := func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("127.0.0.1")}, nil
	}
	called := false
	dial := func(context.Context, string, string) (net.Conn, error) {
		called = true
		return nil, errors.New("unexpected dial")
	}
	_, err := publicDial(lookup, dial)(t.Context(), "tcp", "example.com:80")
	if !errors.Is(err, ErrInvalidURL) || called {
		t.Errorf("publicDial(mixed DNS) = (%v, dial=%t), want (ErrInvalidURL,false)", err, called)
	}
}

func TestPublicDialPinsValidatedIP(t *testing.T) {
	lookups := 0
	lookup := func(context.Context, string, string) ([]netip.Addr, error) {
		lookups++
		return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
	}
	var address string
	wantErr := errors.New("test connection refused")
	dial := func(_ context.Context, _ string, addr string) (net.Conn, error) { address = addr; return nil, wantErr }
	_, err := publicDial(lookup, dial)(t.Context(), "tcp", "example.com:443")
	if address != "8.8.8.8:443" || lookups != 1 || !errors.Is(err, wantErr) {
		t.Errorf("publicDial(example.com) = (%s, lookups=%d, %v), want (8.8.8.8:443,1,test error)", address, lookups, err)
	}
}

func testChecker(t *testing.T, handler http.Handler) *Checker {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	dialer := &net.Dialer{}
	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		return dialer.DialContext(ctx, network, server.Listener.Addr().String())
	}}
	c := &Checker{client: &http.Client{Transport: transport, CheckRedirect: checkRedirect}}
	t.Cleanup(c.Close)
	return c
}

func testMonitor() Monitor {
	return Monitor{URL: "http://example.test/health", Timeout: time.Second, ExpectedMin: 200, ExpectedMax: 299}
}

func TestCheckerHTTPStatus(t *testing.T) {
	for _, code := range []int{200, 204, 503} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			c := testChecker(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code) }))
			result, err := c.Check(t.Context(), testMonitor())
			if err != nil {
				t.Fatalf("Check(HTTP %d) error = %v", code, err)
			}
			if result.StatusCode != code || result.Success != (code < 300) {
				t.Errorf("Check(HTTP %d) = %+v, want matching status and success", code, result)
			}
		})
	}
}

func TestCheckerBlocksPrivateRedirect(t *testing.T) {
	c := testChecker(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://127.0.0.1/admin", http.StatusFound)
	}))
	result, err := c.Check(t.Context(), testMonitor())
	if err != nil || result.Success || result.ErrorKind != "blocked_address" {
		t.Errorf("Check(private redirect) = (%+v,%v), want blocked_address", result, err)
	}
}

func TestCheckerFollowsFiveRedirects(t *testing.T) {
	c := testChecker(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := strconv.Atoi(r.URL.Query().Get("n"))
		if err != nil {
			t.Errorf("redirect counter: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if n > 0 {
			http.Redirect(w, r, "/health?n="+strconv.Itoa(n-1), http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	m := testMonitor()
	m.URL = "http://example.test/health?n=5"
	r, err := c.Check(t.Context(), m)
	if err != nil || !r.Success {
		t.Errorf("Check(five redirects) = (%+v,%v), want success", r, err)
	}
	m.URL = "http://example.test/health?n=6"
	r, err = c.Check(t.Context(), m)
	if err != nil || r.Success {
		t.Errorf("Check(six redirects) = (%+v,%v), want failed result", r, err)
	}
}

func TestCheckerTimeoutAndCancellation(t *testing.T) {
	c := testChecker(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	m := testMonitor()
	m.Timeout = 30 * time.Millisecond
	result, err := c.Check(t.Context(), m)
	if err != nil || result.ErrorKind != "timeout" {
		t.Errorf("Check(timeout) = (%+v,%v), want timeout result", result, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.Check(ctx, m)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Check(canceled parent) error = %v, want context.Canceled", err)
	}
}
