.PHONY: all build test race vet bench clean fmt

BINARY_PROXY := bin/fairshed
BINARY_BENCH := bin/bench

all: fmt vet test

fmt:
	gofmt -s -w .

vet:
	go vet ./...

test:
	go test -v -count=1 ./...

race:
	go test -v -race -count=1 ./...

build:
	mkdir -p bin
	go build -o $(BINARY_PROXY) ./cmd/fairshed
	go build -o $(BINARY_BENCH) ./cmd/bench

bench:
	go run ./cmd/bench

clean:
	rm -rf bin fairshed bench coverage.out coverage.html *.prof
