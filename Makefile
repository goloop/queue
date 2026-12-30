GO ?= go
export GOWORK := off

.PHONY: check build test race fuzz

check: build test
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }
	$(GO) vet ./...
	@test "$$($(GO) list -m all)" = github.com/goloop/queue

build:
	$(GO) build ./...

test:
	$(GO) test -count=1 ./...

race:
	$(GO) test -race -count=1 ./...

fuzz:
	$(GO) test . -run='^$$' -fuzz='^FuzzCron$$' -fuzztime=2m -fuzzminimizetime=1s -parallel=2
