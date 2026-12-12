## Development Deployment

**Options**:
- Docker
- k3d (local kubernetes cluster)
    - K8ssandra operator
    - simple config
- ccm (cassandra cluster manager)

**Chosen**: Docker
**Why**: k3d only brings more complexity to the project, without real benefits as this is only a project cluster for development purposes, unnecessary pvc and K8ssandra operator (waaay overkill) aren't needed. CCM is the native local clusted cassandra deployment tool, but it requires installing additional packages and building cassandra from java source code, which is abnoxious.

### Compose

3 cassandra nodes with config:
```yaml
environment:
  - CASSANDRA_CLUSTER_NAME=anti-interrupt # sets the same cluster_name in each containers /etc/cassandra/conf/cassandra.yaml
  - CASSANDRA_SEEDS=cass1 # one seed in cluster
  # Stable dev environment  
  - MAX_HEAP_SIZE=128M
  - HEAP_NEWSIZE=24M
```

Data persistance is unnecessary as schema migrations, will be handled by **Go** and there is no point in keeping past testing data.

### Cluster-size
Given *replication_factor=3* in a 3 node cluster, each node will hold 100% of the partitions. This doesn't go against any project requirements as none of the assumptions act differently when all data is present in a single node.
More importantly with *RF=3* `QUORUM`, which is $/floor{RF/2} + 1$ tolerates a single node failure, which is needed to show *Simultaneous Speech Onset & Lock-Free Floor Contention (No LWT)* and *High-Frequency Acoustic Telemetry* assumptions.

## Project structure

One Go module and one binary, `anti-interrupt`, with a cobra subcommand per role. Every
participant writes to Cassandra directly; there is no proxy or central server in the data path.

```
.
├── cmd/anti-interrupt/main.go   # cobra root: one signal-aware context, subcommands below
├── cql/                         # numbered migrations (001..008), embedded into the binary
├── internal/
│   ├── schema/                  # `migrate`: keyspace bootstrap, migrations, --clean
│   ├── agent/                   # `agent`: one-shot participant run (HTTP mode is a stub)
│   ├── audit/                   # `audit`: post-run audit command
│   ├── auditor/                 # token-range scan with dedupe and the A2/A4/A5/A6 oracles
│   ├── runtime/                 # participant runtime: rooms, users, modes, summary
│   ├── telemetry/               # 100 Hz frame generator, batching, TTL writes (A1)
│   ├── arbiter/                 # write-wait-read floor claims, heartbeats, priority (A2, A3)
│   ├── accounting/              # idempotent turn ledger + counters (A5)
│   ├── cassandra/               # session factory and CQL statements
│   ├── memstore/                # in-memory store for tests without Cassandra
│   ├── metrics/                 # histograms and counters for the summary
│   ├── config/  domain/         # flags/validation, shared types
│   └── tui/                     # stub, descoped (see PROJECT.md §13)
├── docker-compose.yaml          # 3-node cassandra:4.1 cluster (cass1..cass3, ports 9042-9044)
├── PROJECT.md                   # design source of truth (assumptions A1-A6, data model, protocols)
└── IMPLEMENTATION.md            # implementation notes
```

`schema.cql` in the root is an early draft; the schema that is applied is `cql/`.

# **Commands**

| Command | What it does |
|---|---|
| `migrate` | Creates the keyspace (`--rf`, default 3) and applies pending `cql/` migrations, then exits. `--clean` first drops every migrated table, then re-applies all migrations. |
| `agent` | Without `--host`: one-shot participant run (below), writes a JSON summary and exits. With `--host`: HTTP mode, currently a stub. |
| `audit` | Post-run audit of one run against its summary (below). |
| `tui` | Stub, descoped. |

*Helpers*:
- `make build`: build `./anti-interrupt` (ignored by git)
- `docker compose up -d --wait`: deploys the Cassandra cluster; `--wait` returns only after every node is healthy
- `make cqlsh`: connect to the cluster
- `make connect`: connect to the app keyspace

# **One-shot run**

`agent` without `--host` runs one participant run and exits:

```sh
docker compose up -d --wait
./anti-interrupt migrate --nodes 127.0.0.1:9042      # once; exits when the migrations are applied
./anti-interrupt agent --nodes 127.0.0.1:9042 --rooms 4 --users-per-room 10 --freq 100 --duration 15 --mode random
```

Modes: `random`, `races`, `fairness`, `skew` (default ±60 s offset), `collision`, `scale`, `failure`
(the last two use the baseline workload; the fault is applied externally). `timeout` is rejected
until its chaos hook exists; `audit` is a separate command (below).

The JSON summary (telemetry generated/acked/dropped, claim wins/losses, latency percentiles, ledger
and counter totals, the one-winner-per-turn check) goes to stdout and to
`<data-dir>/<run_id>/summary.json` (`--data-dir ./runs` by default). Room and user ids are prefixed
with the run id, so every run starts at turn 1. Pass a single `--nodes` contact point: the driver
needs all contact points on the same port and discovers the other nodes itself.

# **Audit a run**

```sh
./anti-interrupt audit --nodes 127.0.0.1:9042 --summary runs/<run_id>/summary.json
```

Scans the whole `audio_telemetry` ring with deduplication and compares the run's rooms with the
summary (A6), checks one winner per turn in `floor_claims` (A2), compares `room_call_counters`
with `completed_speech_turns` (A5) and, when `room_active_state*` rows exist, checks torn rows
(A4). The JSON report goes to stdout and next to the summary as `audit.json`; a non-zero exit
means an oracle failed. Expired telemetry leaves tombstones that make scan pages slow; raise
`--page-timeout` if a scan stops as `cancelled`.
