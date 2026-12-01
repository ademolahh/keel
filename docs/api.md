# API

| Method | Path | Body or query | Success |
|---|---|---|---|
| `POST` | `/set` | `{"key": "a", "value": "1"}` | `201` |
| `POST` | `/delete` | `{"key": "a"}` | `204` |
| `GET` | `/get` | `?key=a` | `200` with `{"key": "a", "value": "1"}`, or `404` |

## Errors and retries

A `503` with `Retry-After` changed nothing and is safe to retry. A `503` without it is a write that may still apply.

To retry a write safely, give it a `client_id` and a `seq` that goes up by one with each new write from that client. A write whose `seq` is not above the last one applied is skipped.

```sh
curl -X POST -d '{"key":"a","value":"1","client_id":"c1","seq":1}' localhost:8081/set
```

## Operations

| Path | Returns |
|---|---|
| `/leader` | The leader's ID and address, or `503`. |
| `/leader/healthz` | `200` only on the leader. Use it as a load balancer health check. |
| `/state` | Term, vote and log size. |
| `/healthz` | `200` while the process is serving. |
| `/readyz` | `200` once the node knows a leader and has caught up. |
| `/metrics` | Prometheus metrics. |
