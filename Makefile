.PHONY: build test test-fstore

build:
	go build -o bin/fos-indexer ./cmd/fos-indexer
	go build -o bin/fos-ffs-bridge ./cmd/fos-ffs-bridge

test:
	go test -race -count=1 -v ./...

test-fstore:
	CGO_ENABLED=1 go test -race -count=1 -tags="fstore" -v ./...
