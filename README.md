# gh-go

A Go gRPC service template with a small key-value API. Data lives in memory and resets on restart.

```sh
go run ./cmd/frontend
```

The server listens on port `5051`. Set `PORT` to change it. Logs go to stdout as JSON.
On shutdown the server stays open for 15s, then drains for up to `DRAIN_TIMEOUT` (default `10s`).
Set `OTEL_EXPORTER_OTLP_ENDPOINT` to export traces and metrics over gRPC.

See [Contributing](CONTRIBUTING.md) for tests and code generation.
