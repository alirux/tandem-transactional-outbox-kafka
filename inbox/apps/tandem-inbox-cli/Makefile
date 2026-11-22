.PHONY: generate docs build e2e test lint fmt

# Pinned, so a local run and CI lint with exactly the same rule set - an unpinned linter
# turns a routine version bump into a surprise red build on an untouched file.
GOLANGCI_LINT_VERSION := v2.6.2

# The Go it runs on is pinned too, to go.mod's `go` directive, the version CI's setup-go installs:
# the linter reads the compiler's export data through the golang.org/x/tools it was released with,
# and a newer local Go can write a format that copy cannot read. If the local Go differs, the go
# command downloads that toolchain once.
GOLANGCI_LINT = GOTOOLCHAIN=go$(shell go list -m -f '{{.GoVersion}}') go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# Regenerates internal/client/generated.go from ../../docs/admin-api.openapi.yaml (docs/LLD-cli.md
# section 1). Run after the contract changes; CI reruns it and fails on a diff.
generate:
	go generate ./...

# Regenerates the command reference of the user guide, ../../guide/cli-reference/, from the
# live cobra command tree (docs/LLD-cli.md section 7). CI reruns it and fails on a diff.
docs:
	go run ./cmd/gendocs

build:
	go build -o bin/tandem-inbox-cli ./cmd/tandem-inbox-cli

# The end to end test (docs/LLD-cli.md section 8): PostgreSQL and the standalone server's image
# with docker compose, then every command as a built binary. Needs the image tagged
# tandem-inbox-admin-server:local (see ../tandem-inbox-admin-server/Dockerfile).
e2e: build
	go test -tags e2e -count=1 ./e2e/...

test:
	go test ./... -race -coverprofile=coverage.out -covermode=atomic
	# generated.go is oapi-codegen output and cmd/gendocs a tool that is never shipped: neither
	# carries a coverage signal, so both are stripped from the profile.
	grep -v -e '/internal/client/generated.go:' -e '/cmd/gendocs/' coverage.out > coverage.out.tmp
	mv coverage.out.tmp coverage.out

# golangci-lint covers what `go vet` alone does not: dead code, unchecked errors,
# staticcheck. Configured in .golangci.yml, and run identically by CI.
#
# Two invocations on purpose: `run` does not report formatting - in golangci-lint v2 the
# formatters moved out of the analysis pass - so `fmt --diff` is what actually fails the
# build on unformatted code. It prints the diff rather than rewriting; `make fmt` applies it.
lint:
	$(GOLANGCI_LINT) fmt --diff
	$(GOLANGCI_LINT) run

fmt:
	$(GOLANGCI_LINT) fmt
