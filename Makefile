.PHONY: build run test clean

build:
	go build -o bin/contrabass ./cmd/contrabass/

run: build
	./bin/contrabass -port 8080

test:
	go test ./...

clean:
	rm -rf bin/

# Quick smoke test
smoke:
	@echo "--- Creating database ---"
	curl -s -X POST localhost:8080/db/myapp | jq
	@echo "\n--- Creating table ---"
	curl -s -X POST localhost:8080/db/myapp/users | jq
	@echo "\n--- Put document ---"
	curl -s -X PUT localhost:8080/db/myapp/users/1 -H 'Content-Type: application/json' -d '{"name":"kim","age":30}' | jq
	@echo "\n--- Get document ---"
	curl -s localhost:8080/db/myapp/users/1 | jq
	@echo "\n--- List databases ---"
	curl -s localhost:8080/db | jq
	@echo "\n--- List tables ---"
	curl -s localhost:8080/db/myapp | jq
	@echo "\n--- List keys ---"
	curl -s localhost:8080/db/myapp/users | jq
	@echo "\n--- Log entries ---"
	curl -s localhost:8080/log | jq
	@echo "\n--- Status ---"
	curl -s localhost:8080/status | jq
