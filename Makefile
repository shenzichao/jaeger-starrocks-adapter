.PHONY: proto build test vet lint check

PROTO_TOOLS_PATH := $(shell go env GOPATH)/bin

proto:
	PATH="$(PROTO_TOOLS_PATH):$$PATH" buf dep update
	PATH="$(PROTO_TOOLS_PATH):$$PATH" buf generate

build:
	go build ./...

test:
	go test ./...

vet:
	go vet ./...

lint:
	PATH="$(PROTO_TOOLS_PATH):$$PATH" buf lint

check: build vet lint test
