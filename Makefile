BUF ?= go run github.com/bufbuild/buf/cmd/buf@v1.72.0
PYTHON ?= python3

.PHONY: build test test-go test-python lint generate-proto verify-generated

build:
	go build -trimpath -o bin/ ./cmd/...

test: test-go test-python

test-go:
	go test -race ./...

# Linux only; needs the packages in scripts/requirements. Tests that use kubectl or
# promtool are skipped if kubectl is not installed or PROMTOOL does not name promtool.
test-python: build
	ENERGYOPS_TEST_BINARY=$(CURDIR)/bin/energyops \
		$(PYTHON) -m unittest discover -s scripts/tests -p 'test_*.py'

lint:
	golangci-lint run ./...

generate-proto:
	$(BUF) generate

verify-generated: generate-proto
	git diff --exit-code -- internal/meter/proto
