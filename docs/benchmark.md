# Benchmark

A [k6](https://k6.io) run of [scripts/test.js](../scripts/test.js). Each iteration writes a key, reads it back and checks the value.

## Setup

- Five Keel nodes on `c7i.large` (2 vCPU, 4 GiB) across three availability zones in `us-east-1`, each with a gp3 EBS volume.
- An Application Load Balancer that sends every request to the leader.
- k6 on a separate `c7i.large` in the same VPC.

```sh
terraform -chdir=infra apply
./infra/scripts/image.sh            # push the image to ECR
./infra/scripts/deploy.sh           # start Keel on every node
./infra/scripts/copy-load-test.sh   # copy test.js to the k6 instance
```

Then run `k6 run test.js` on the k6 instance.

## Load

2,000, 3,000 and 4,000 iterations a second, holding each for 60 seconds: 5 minutes in all. Values are about 260 bytes, over about 50,000 keys.

## Results

| | |
|---|---|
| Requests | 1,634,935 (5,450 a second) |
| Failed requests | 0 |
| Latency p50 / p90 / p95 / p99 | 7.81 / 14.04 / 22.57 / 39.52 ms |
| Latency max | 460 ms |

## Findings

- **Disk is the main cost.** Nodes spent 35 to 47% of their CPU time waiting on EBS fsyncs.
- **Snapshots used to stall the leader.** Writing a large snapshot while holding the Raft lock most likely delayed heartbeats past the election timeout, and runs failed at 1,500 to 4,900 iterations a second. The snapshot is now written outside the lock.
