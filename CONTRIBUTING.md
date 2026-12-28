# Contributing

Use the Go version in [go.mod](go.mod) and [just](https://just.systems/).

- `just test` regenerates code, runs checks, and tests with race detection and shuffling.
- `just gen` refreshes protobuf and SQL code after schema changes.
- `just docker` builds `localhost/frontend`.

Apply suggested fixes with `go fix ./...`. Manage pinned tools with `go -C tools get -tool <package>@<version>`.
