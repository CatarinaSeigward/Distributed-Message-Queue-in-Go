.PHONY: build test bench lint docker clean

build:
	go build -o bin/gomqd ./cmd/gomqd
	go build -o bin/gomq-producer ./cmd/gomq-producer
	go build -o bin/gomq-consumer ./cmd/gomq-consumer
	go build -o bin/gomq-bench ./cmd/gomq-bench

test:
	go test -v -race ./...

bench:
	go test -bench=. -benchmem ./benchmarks/

lint:
	golangci-lint run ./...

docker:
	docker-compose -f deploy/docker-compose.yml up --build

clean:
	rm -rf bin/ /tmp/gomq-test-* /tmp/gomq-cluster
