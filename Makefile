.PHONY: proto test race bench load up down

proto:
	protoc -I proto --go_out=gen --go_opt=paths=source_relative \
		--go-grpc_out=gen --go-grpc_opt=paths=source_relative proto/mediaflow/v1/jobs.proto

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

bench:
	go test -run xxx -bench . -benchmem ./internal/jobs ./internal/server

load:
	MEDIAFLOW_LOAD=1 go test ./internal/e2e -run TestLoadRealFFmpeg -count=1 -v -timeout 30m

up:
	docker compose up --build -d

down:
	docker compose down
