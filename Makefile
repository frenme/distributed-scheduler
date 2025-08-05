.PHONY: build test clean docker-build docker-up docker-down

build:
	go build -o bin/scheduler ./cmd/scheduler
	go build -o bin/worker ./cmd/worker

test:
	go test ./...

clean:
	rm -rf bin/

docker-build:
	docker build -f Dockerfile.scheduler -t distributed-scheduler:latest .
	docker build -f Dockerfile.worker -t distributed-worker:latest .

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

docker-logs:
	docker-compose logs -f

run-scheduler:
	go run ./cmd/scheduler

run-worker:
	go run ./cmd/worker

deps:
	go mod download
	go mod tidy

proto:
	cd pkg/api/grpc && protoc --go_out=. --go-grpc_out=. scheduler.proto

lint:
	golangci-lint run

format:
	go fmt ./...