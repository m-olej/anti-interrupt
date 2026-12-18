# Anti-Interrupt

Lock-free floor control for a video call on Cassandra (no LWT, no DELETE on floor state).

- **Report** (Polish): [docs/REPORT.md](docs/REPORT.md): schema, assumptions A1–A6, measurements, limitations
- **Lab runbook and demo scenario** (Polish): [docs/LAB.md](docs/LAB.md)
- **Design source of truth**: [PROJECT.md](PROJECT.md)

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
├── docs/                        # REPORT.md (results), LAB.md (runbook, demo)
├── scripts/                     # failure-demo.sh, stress.sh, gen-schema.sh
├── PROJECT.md                   # design source of truth (assumptions A1-A6, data model, protocols)
└── IMPLEMENTATION.md            # implementation notes
```

`schema.cql` in the root is an early draft; the schema that is applied is `cql/`.

# **Commands**

| Command | What it does |
|---|---|
| `migrate` | Creates the keyspace (`--rf`, default 3) and applies pending `cql/` migrations, then exits. `--clean` first drops every migrated table, then re-applies all migrations. |
| `agent` | Without `--host`: one-shot participant run (below), writes a JSON summary and exits. With `--host`: HTTP mode, currently a stub. |
| `audit` | Post-run audit of a run against its clients' summaries (below). |
| `table` | Collects finished run directories into one CSV/Markdown results table. |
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
`<data-dir>/<run_id>/<client_id>/summary.json` (`--data-dir ./runs` by default). Room ids are
`<run tag>-room-NNN`, user ids `<run tag>-<client_id>-uRRR-UUU`, so every run starts at turn 1 and
clients of one run share rooms but never users. Pass a single `--nodes` contact point: the driver
needs all contact points on the same port and discovers the other nodes itself.

# **Run on several machines**

All clients of one run use the same `--run-id` and `--start-at`, and each its own `--client-id`
(default: the hostname, so give it explicitly when two clients share a machine). They play
`--rooms` × `--users-per-room` users each in the **same** rooms, so they contend for the same floor
across machines. `--start-at` makes every client wait for the same wall-clock instant; keep the
machines' clocks in sync with NTP (`timedatectl` should say `System clock synchronized: yes`).

```sh
# once, on any machine (CASS = one Cassandra node reachable from every client, e.g. 10.0.0.5:9042)
./anti-interrupt migrate --nodes $CASS
RUN=$(uuidgen)                                           # share it with the other machines
START=$(date -u -d '+1 minute' +%Y-%m-%dT%H:%M:%SZ)      # same value on every machine

# on machine 1, 2 and 3 (same RUN and START, a different --client-id on each)
./anti-interrupt agent --nodes $CASS --run-id $RUN --start-at $START --client-id lab-01 \
    --rooms 4 --users-per-room 10 --freq 100 --duration 60 --mode races

# afterwards: copy every machine's runs/$RUN/ into one runs/$RUN/ (one lab-NN/ directory each)
scp -r lab-02:anti-interrupt/runs/$RUN/lab-02 runs/$RUN/
scp -r lab-03:anti-interrupt/runs/$RUN/lab-03 runs/$RUN/
./anti-interrupt audit --nodes $CASS --run-dir runs/$RUN
```

A client refuses a `--start-at` that is more than a second in the past. Each client's
`multi_winner_turns` only sees its own users; the audit checks one winner per turn across all
clients. In `fairness` mode every client has its own moderator per room.

# **Fault-tolerance demo**

```sh
make build && docker compose up -d --wait
make fault-one     # docker stop cass2 15 s into a 60 s run, docker start at 40 s
make fault-two     # the same with cass2 and cass3: QUORUM is lost for 25 s
make fault-netem   # tc netem "delay 200ms 50ms loss 5%" on cass2 instead (pulls nicolaka/netshoot for tc)
# or with your own settings and agent flags:
DURATION=90 FAULT_AT=20 RECOVER_AT=60 MODE=random scripts/failure-demo.sh two-down --users-per-room 20
```

The script runs one client (`--client-id failure-<scenario>`), injects the fault, undoes it, waits
until all nodes are Up/Normal and no node has pending hints, and audits the run. Everything lands in
`runs/<run_id>/`: the summary, the client log, `faults.ndjson` (run start, fault, recovery, cluster
healthy, hints drained, audit exit codes, with UTC times), `nodetool status` before/during/after,
`audit-early.json` (right after recovery) and `audit.json` (after hinted handoff).

What to expect on the compose cluster (RF = 3, claims at QUORUM, telemetry at ONE):
- **one node down:** claims keep working (a few `timeout` errors until the driver marks the node
  down), no turn with several winners, no telemetry lost.
- **two nodes down:** claims fail fast with `unavailable` (or `timeout`), counted in
  `floor.error_kinds`; the client does not hang and wins turns again after recovery. Telemetry at
  ONE is still accepted, but the writer queue overflows while requests to dead replicas time out
  (`telemetry.dropped_queue`). Frames acked at ONE during the outage are missing from QUORUM reads
  until hints are replayed, so `audit-early.json` reports `loss` and `audit.json` `no_loss`. A
  ledger write that timed out can still be applied (`ledger.applied_after_err`); the audit accepts
  rows between the acknowledged and the acknowledged plus failed writes.
- **netem on one node:** nothing fails outright, but the slow node coordinates about a third of the
  token-aware writes: telemetry p99 rises to ~240 ms and the writer queue overflows (more dropped
  frames than with two nodes down), claim acquisition p99 reaches ~1.4 s with some `timeout`
  errors; still no turn with several winners and no acked frame lost.

# **Stress test**

```sh
make build && docker compose up -d --wait
make stress                                   # baseline (4 × 10 × 100 Hz) + users_per_room 10/25/50/100
SWEEP="10 50 100" DURATION=60 scripts/stress.sh --telemetry_concistency QUORUM   # variant
./anti-interrupt table runs/<id1> runs/<id2> --csv results.csv   # table over any run dirs
```

Each run (30 s, `--seed 1`, mode `random`) is audited and gets `label`, `audit.json` and
`nodetool tablestats/tablehistograms` for `audio_telemetry` (after a flush; table-wide numbers)
in its run directory. The script ends with `runs/stress-<time>.md` and `.csv`, one row per run:
offered vs acked frames/s, drops, telemetry write p50/p99, claim latency, multi-winner turns and the
audit verdict (the CSV has every column, also rows per (room, minute) partition and the largest
partition). The saturation point is the first row where acked frames/s stops following the offered
load, drops appear and p99 jumps. For several machines run each row with a shared `--run-id`/
`--start-at` and pass the run directories to `table`; it sums the clients of a run.

# **Audit a run**

```sh
./anti-interrupt audit --nodes 127.0.0.1:9042 --run-dir runs/<run_id>
# or: --summary runs/<run_id>/<client_id>/summary.json, repeated once per client
```

Merges the summaries of every client of the run (same run id and frequency, distinct client ids;
frames, acks and ledger rows are summed), then scans the whole `audio_telemetry` ring with
deduplication and compares the run's rooms with the merged totals (A6), checks one winner per turn
in `floor_claims` (A2), compares `room_call_counters` with `completed_speech_turns` (A5) and, when
`room_active_state*` rows exist, checks torn rows (A4). The JSON report goes to stdout and to
`audit.json` in the run directory (next to the summary when a single `--summary` is given); a
non-zero exit means an oracle failed. Expired telemetry leaves tombstones that make scan pages
slow; raise `--page-timeout` if a scan stops as `cancelled`.
