FROM golang:1.27.3-bookworm@sha256:dc0963f32053e4bc451d24d87e3892d42d01021b61f093e98eb95c0352bb84b0 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/uptime-monitor ./cmd/bot

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates gosu \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/uptime-monitor /usr/local/bin/uptime-monitor
COPY docker-entrypoint.sh /usr/local/bin/uptime-entrypoint
WORKDIR /app
RUN mkdir -p /app/data && chmod 755 /usr/local/bin/uptime-entrypoint
ENV DATA_DIR=/app/data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["/usr/local/bin/uptime-monitor", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/uptime-entrypoint"]
