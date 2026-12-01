# Keel

[![ci](https://github.com/ademolahh/keel/actions/workflows/ci.yml/badge.svg)](https://github.com/ademolahh/keel/actions/workflows/ci.yml)

A key-value store replicated with [Raft](https://raft.github.io/raft.pdf), written in Go. Nodes talk to each other over gRPC and serve clients over HTTP. It does leader election, log replication and snapshots. A write is fsynced before it is acknowledged, and a retried write is never applied twice.

## Run locally

```sh
docker compose up --build
```

This starts a five-node cluster on your machine, on `localhost:8081` to `localhost:8085`. Send requests to any of them, and a follower forwards them to the leader.

```sh
curl -X POST -d '{"key":"a","value":"1"}' localhost:8081/set
curl localhost:8081/get?key=a
```

## Performance

Measured on a separate cluster on AWS, not the local Compose one: five `c7i.large` instances deployed with the Terraform in [infra](infra), behind a load balancer. [k6](https://k6.io) drove it up to 4,000 iterations a second, each a write and a read back.

| | |
|---|---|
| Requests | 1,634,935 over 5 minutes |
| Failed requests | 0 |
| Latency p50 / p95 / p99 | 7.81 / 22.57 / 39.52 ms |

[docs/benchmark.md](docs/benchmark.md) has the setup and what the runs showed.

## Linearizability

A write returns once it is committed, and a read sees every write that returned before it. [A test](internal/server/linearizability_test.go) runs 8 clients doing random gets, sets and deletes against a three-node cluster, once while it is steady and once while its leader is stopped, and checks the recorded history with [Porcupine](https://github.com/anishathalye/porcupine).

```sh
go test -run TestLinearizable ./internal/server
```

## Docs

- [API](docs/api.md): endpoints, errors and retries.
- [Design](docs/design.md): how it works, storage and configuration.
- [Benchmark](docs/benchmark.md): the AWS load test.
