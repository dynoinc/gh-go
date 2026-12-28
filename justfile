gen:
        go tool -modfile=tools/go.mod buf generate proto
        find . -name sqlc.yaml -print0 | xargs -0 -n 1 go tool -modfile=tools/go.mod sqlc generate -f
        go tool -modfile=tools/go.mod goimports -local github.com/dynoinc/gh-go -w .
        go mod tidy
        go -C tools mod tidy

lint: gen _checks

# Run read-only checks concurrently once generation is complete.
[parallel]
_checks: _proto _fix _vet _staticcheck _vuln _golangci

_proto:
        go tool -modfile=tools/go.mod buf lint proto
        go tool -modfile=tools/go.mod buf breaking proto --against '.git#branch=origin/main,subdir=proto'

_fix:
        go fix -diff ./...

_vet:
        go vet ./...

_staticcheck:
        go tool -modfile=tools/go.mod staticcheck ./...

_vuln:
        go tool -modfile=tools/go.mod govulncheck ./...

_golangci:
        go tool -modfile=tools/go.mod golangci-lint run ./...

test: lint
        go test -race -shuffle=on ./...

docker:
        docker build -t localhost/frontend .
