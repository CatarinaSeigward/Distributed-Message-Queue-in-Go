# GoMQ

A distributed message queue built in Go, inspired by NSQ.

## Features

- Topic/Channel fan-out pub/sub with at-least-once delivery
- WAL-backed durability with batched writes (50ms / 512 msgs)
- 3-node cluster via simplified Raft (leader election + log replication)
- Custom binary TCP protocol with RDY flow control
- Prometheus metrics + Grafana dashboard

## Quick Start

```bash
make build
./bin/gomqd --tcp-addr 127.0.0.1:4150 --data-dir /tmp/gomq

# publish
echo "hello" | ./bin/gomq-producer --addr 127.0.0.1:4150 --topic test

# consume
./bin/gomq-consumer --addr 127.0.0.1:4150 --topic test --channel worker1
```

## Cluster (Docker Compose)

```bash
cd deploy && docker-compose up --build
```

3 brokers (4150/4250/4350) + Prometheus (9090) + Grafana (3000, admin/admin).

## Benchmark

```bash
make bench
# Target: >= 8K msgs/sec, P50 < 5ms, P99 < 50ms
```

## Project Layout

```
cmd/            CLI entrypoints (gomqd, gomq-producer, gomq-consumer, gomq-bench)
internal/       Core packages (broker, wal, protocol, cluster, message, metrics)
pkg/client/     Go client library (Producer, Consumer)
config/         Configuration with env vars + CLI flags
deploy/         Docker Compose, Prometheus, Grafana
benchmarks/     Throughput & latency benchmarks
```

## License

MIT
