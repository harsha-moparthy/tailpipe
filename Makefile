# Everything here runs offline with no credentials. The self-check drives real
# OTLP traffic through the collector and gates on the project's three claims
# (retention, reconciliation, payload isolation), so the numbers in the README
# are reproduced by `make selfcheck`, not trusted.

GO      ?= go
BIN     := bin
STAMP   := $(shell date -u +%Y%m%d-%H%M%S)
RESULTS := results/run-$(STAMP)

.PHONY: all
all: lint test build

.PHONY: build
build:
	@mkdir -p $(BIN)
	$(GO) build -o $(BIN)/tailpiped ./cmd/tailpiped
	$(GO) build -o $(BIN)/aigen     ./cmd/aigen
	$(GO) build -o $(BIN)/verify    ./cmd/verify

.PHONY: test
test:
	$(GO) test ./... -race -count=1

.PHONY: lint
lint:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed:"; gofmt -l .; exit 1; }
	$(GO) vet ./...

# The end-to-end gate: load -> drain -> verify retention + reconciliation +
# leak scan. Exits non-zero if any claim fails.
.PHONY: selfcheck
selfcheck: build
	./scripts/selfcheck.sh

# The measured run behind results/: sustained rate, burst phase, redelivery
# injection, full verification. Writes everything under results/run-<stamp>/.
.PHONY: bench
bench: build
	RESULTS_DIR=$(RESULTS) ./scripts/bench.sh

.PHONY: clean
clean:
	rm -rf $(BIN) run
