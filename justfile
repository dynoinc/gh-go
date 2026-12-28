gen:
        go tool buf generate proto
        find . -name sqlc.yaml | xargs go tool sqlc generate -f
        go tool goimports -local github.com/dynoinc/gh-go -w .
        go mod tidy

lint: gen _checks

# Run read-only checks concurrently once generation is complete.
[parallel]
_checks: _proto _fix _vet _staticcheck _vuln _golangci

_proto:
        go tool buf lint proto
        go tool buf breaking proto --against '.git#branch=origin/main,subdir=proto'

_fix:
        go fix -diff ./...

_vet:
        go vet ./...

_staticcheck:
        go tool staticcheck ./...

_vuln:
        go tool govulncheck ./...

_golangci:
        go tool golangci-lint run ./...

test: lint
        go test -race -shuffle=on ./...

docker:
        docker build -t localhost/frontend .
