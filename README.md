# gh-go

A Go gRPC service template with a small key-value API. Data lives in memory and resets on restart.

```sh
go run ./cmd/frontend
```

The server listens on port `5051`. Set `PORT` to change it. Logs go to stdout as JSON.
[.env.example](.env.example) lists shutdown and telemetry settings.

See [Contributing](CONTRIBUTING.md) for tests and code generation.
