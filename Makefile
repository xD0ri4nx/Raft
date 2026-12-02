.PHONY: build proto test demo

build:
	go build -o bin/raft-server ./cmd/server

proto:
	protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. proto/raft.proto

test:
	go test -v -race ./...

demo: build
	bash scripts/demo.sh
