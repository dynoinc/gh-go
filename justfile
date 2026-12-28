# CI can reuse the binaries built from tools/go.mod.
tool_bin := ''
tool := if tool_bin == '' { 'go tool -modfile=tools/go.mod ' } else { tool_bin + '/' }

gen:
        {{tool}}buf generate proto
        find . -name sqlc.yaml -print0 | xargs -0 -n 1 {{tool}}sqlc generate -f
        {{tool}}goimports -local github.com/dynoinc/gh-go -w .
        go mod tidy
        if [ -z '{{tool_bin}}' ]; then go -C tools mod tidy; fi

lint: gen _checks

# Run read-only checks concurrently once generation is complete.
[parallel]
_checks: _proto _fix _vet _staticcheck _vuln _golangci

_proto:
        {{tool}}buf lint proto
        {{tool}}buf breaking proto --against '.git#branch=origin/main,subdir=proto'

_fix:
        go fix -diff ./...

_vet:
        go vet ./...

_staticcheck:
        {{tool}}staticcheck ./...

_vuln:
        {{tool}}govulncheck ./...

_golangci:
        {{tool}}golangci-lint run --timeout=3m ./...

[parallel]
_test: _checks _race

test: gen _test

_race:
        go test -race -shuffle=on ./...

docker:
        docker build -t localhost/frontend .
