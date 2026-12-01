# Design

![Inside a Keel node](architecture.png)

- **Replication.** One replicator per follower sends every entry it is missing in one `AppendEntries`, so writes that arrive together travel together.
- **Durability.** One fsync covers every write waiting on it. A node counts an entry towards a majority only once it is synced.
- **Reads.** A read confirms leadership with one heartbeat round, shared with concurrent reads, and does not write to the log.
- **Snapshots.** After `SNAPSHOT_THRESHOLD` bytes of log, the store is snapshotted and the log trimmed. The snapshot is written without the Raft lock, so heartbeats keep going out.
- **Elections.** A follower starts an election after 150 to 300 ms without a heartbeat. A node that has heard from a leader in the last 150 ms refuses to vote, so a lagging node cannot depose a working leader.

## Storage

| File | Holds |
|---|---|
| `DATA_DIR/persist/raft.state` | Current term and vote. |
| `DATA_DIR/persist/raft.log` | Log entries after the last snapshot, each with a CRC-32C. |
| `DATA_DIR/snapshot/raft.snapshot` | The latest snapshot. |

## Configuration

| Variable | Example | Meaning |
|---|---|---|
| `ID` | `1` | This node's ID, which must appear in `PEERS`. |
| `PEERS` | `1=raft-1:7000:8080,2=raft-2:7000:8080` | Every node as `id=host:raft-port:http-port`. |
| `DATA_DIR` | `/data` | Where state is stored. |
| `SNAPSHOT_THRESHOLD` | `4194304` | Bytes of log before a snapshot. Defaults to 4 MB. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. |
