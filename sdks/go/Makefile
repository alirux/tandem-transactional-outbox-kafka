.PHONY: lint fmt test conformance e2e check-module

# The version of apps/tandem-cli/Makefile, so that both Go modules of the repository follow the same rules.
GOLANGCI_LINT_VERSION := v2.6.2

# The linter reads what the compiler exports, so it runs on the Go of go.mod: a newer local one may write a
# format it cannot read.
GOLANGCI_LINT = GOTOOLCHAIN=go$(shell go list -m -f '{{.GoVersion}}') go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# The packages whose coverage the tests of the other module add to.
SDK_PACKAGES = tandem.codingful.com/sdks/go/tandem,tandem.codingful.com/sdks/go/internal/contract

# A test that does not find the vectors or its services fails instead of being skipped.
export TANDEM_VECTORS_REQUIRED = 1

CONFORMANCE = docker compose --file conformance/compose.yaml --project-name tandem-sdk-go-conformance --profile conformance
E2E = docker compose --file conformance/compose.yaml --project-name tandem-sdk-go-e2e --profile e2e

# golangci-lint checks one module at a time. `run` does not report formatting, `fmt --diff` does.
lint:
	$(GOLANGCI_LINT) fmt --diff
	$(GOLANGCI_LINT) run
	cd conformance && $(GOLANGCI_LINT) fmt --diff --config ../.golangci.yml
	cd conformance && $(GOLANGCI_LINT) run --config ../.golangci.yml

fmt:
	$(GOLANGCI_LINT) fmt
	cd conformance && $(GOLANGCI_LINT) fmt --config ../.golangci.yml

# The rules and the texts, without a database. -count=1 because go does not watch files outside the module, and
# would replay a pass after a change of the vectors.
test:
	go test -v -count=1 -race -covermode=atomic -coverprofile=coverage.out ./...

# The rows, on every PostgreSQL version at once: the versions share no container. The output of each is
# printed when all have finished, and its last line says how it ended. What a killed run left is removed first,
# here and in e2e.
POSTGRES_VERSIONS = 14 16 18

conformance:
	@set -e; \
	trap '$(CONFORMANCE) down --volumes --timeout 1' EXIT; \
	trap 'exit 130' INT TERM; \
	$(CONFORMANCE) down --volumes --timeout 1; \
	$(CONFORMANCE) up --detach --wait; \
	for version in $(POSTGRES_VERSIONS); do \
		address=$$($(CONFORMANCE) port postgres-$$version 5432); \
		( \
			cd conformance; \
			if TANDEM_TEST_POSTGRES_URL="postgres://tandem:tandem@$$address/tandem?sslmode=disable" \
				go test -v -count=1 -skip '^TestTheRelay' -covermode=atomic -coverpkg=$(SDK_PACKAGES) \
				-coverprofile=../coverage-postgres-$$version.out . > ../conformance-$$version.log 2>&1; \
			then echo passed >> ../conformance-$$version.log; \
			else echo FAILED >> ../conformance-$$version.log; fi \
		) & \
	done; \
	wait; \
	failed=0; \
	for version in $(POSTGRES_VERSIONS); do \
		echo "PostgreSQL $$version"; \
		cat conformance-$$version.log; \
		test "$$(tail -n 1 conformance-$$version.log)" = passed || failed=1; \
	done; \
	test $$failed = 0; \
	echo "mode: atomic" > coverage-conformance.out; \
	for version in $(POSTGRES_VERSIONS); do \
		tail -n +2 coverage-postgres-$$version.out >> coverage-conformance.out; \
	done

# The events, through the latest released relay. It is pulled each time, because the tag moves.
e2e:
	@set -e; \
	trap '$(E2E) down --volumes --timeout 1' EXIT; \
	trap 'exit 130' INT TERM; \
	$(E2E) down --volumes --timeout 1; \
	$(E2E) pull --quiet relay; \
	$(E2E) up --detach --wait || { $(E2E) logs relay; exit 1; }; \
	outbox=$$($(E2E) port outbox 5432); \
	kafka=$$($(E2E) port kafka 9094); \
	TANDEM_TEST_POSTGRES_URL="postgres://tandem:tandem@$$outbox/tandem?sslmode=disable" \
	TANDEM_TEST_KAFKA_BROKER="$$kafka" \
		go -C conformance test -v -count=1 -run '^TestTheRelay' . || { $(E2E) logs relay; exit 1; }

# What a caller downloads is this module and nothing else.
check-module:
	@test "$$(go list -m all)" = "$$(go list -m)" || { echo "go.mod must require no module"; exit 1; }
	@test ! -e go.sum || { echo "a module without dependencies has no go.sum"; exit 1; }
	go mod tidy -diff
	cd conformance && go mod tidy -diff
