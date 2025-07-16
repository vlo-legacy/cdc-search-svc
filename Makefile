include .envrc

.PHONY: test
test:
	@go test -v ./...

.PHONY: run
run: 
	@go run ./cmd/api

.PHONY: redis-migrate
redis-migrate: 
	@go run ./cmd/api redis-migrate