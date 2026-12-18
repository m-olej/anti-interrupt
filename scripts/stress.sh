#!/usr/bin/env bash
# Stress test (issue #7, reduced): a baseline run plus a users_per_room sweep, each audited, all
# collected into one results table.
#
#   scripts/stress.sh                  # baseline + sweep on this machine, one client
#   SWEEP="10 50" DURATION=20 scripts/stress.sh --telemetry_concistency QUORUM   # extra agent flags
#
# Environment (defaults in brackets):
#   BIN [./anti-interrupt]  NODES [127.0.0.1:9042]  RUNS [./runs]  CLIENT [stress-$(hostname -s)]
#   DURATION [30] s per run   SEED [1]   MODE [random]   ROOMS [4]   FREQ [100]
#   BASE_USERS [10]           users per room of the baseline (4 × 10 × 100 Hz = 4000 frames/s)
#   SWEEP ["10 25 50 100"]    users per room of the sweep
#   AUDIT [1]                 audit every run (0 skips; the scan grows with the table)
#   PAUSE [5] s between runs, so one run's backlog does not leak into the next
#
# Per run, in $RUNS/<run_id>/: <client>/summary.json, agent.log, label, audit.json,
# nodetool-tablestats.txt and nodetool-tablehistograms.txt for audio_telemetry (after a flush;
# these describe the whole table, not only this run). At the end:
#   $RUNS/stress-<UTC time>.csv and .md   one row per run (`anti-interrupt table`)
#
# On several machines run the same matrix by hand with a shared --run-id/--start-at per row (see
# README, "Run on several machines"), then `anti-interrupt table runs/<id> ...` over the run dirs.
set -uo pipefail

BIN=${BIN:-./anti-interrupt}
NODES=${NODES:-127.0.0.1:9042}
RUNS=${RUNS:-./runs}
CLIENT=${CLIENT:-stress-$(hostname -s)}
DURATION=${DURATION:-30}
SEED=${SEED:-1}
MODE=${MODE:-random}
ROOMS=${ROOMS:-4}
FREQ=${FREQ:-100}
BASE_USERS=${BASE_USERS:-10}
SWEEP=${SWEEP:-10 25 50 100}
AUDIT=${AUDIT:-1}
PAUSE=${PAUSE:-5}

[[ -x $BIN ]] || {
	echo "$BIN not found: run make build (or set BIN)" >&2
	exit 2
}
mkdir -p "$RUNS"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
dirs=()

nodetool_stats() { # nodetool_stats <dir>: flush memtables, then save table stats
	local n
	for n in cass1 cass2 cass3; do docker exec "$n" nodetool flush anti_interrupt audio_telemetry >/dev/null 2>&1; done
	docker exec cass1 nodetool tablestats anti_interrupt.audio_telemetry >"$1/nodetool-tablestats.txt" 2>&1
	docker exec cass1 nodetool tablehistograms anti_interrupt.audio_telemetry >"$1/nodetool-tablehistograms.txt" 2>&1
}

run_one() { # run_one <label> <users_per_room> [extra agent flags]
	local label=$1 users=$2
	shift 2
	local id dir
	id=$(cat /proc/sys/kernel/random/uuid)
	dir=$RUNS/$id
	mkdir -p "$dir"
	echo "$label" >"$dir/label"
	echo "== $label: $ROOMS rooms × $users users × $FREQ Hz, $DURATION s, run $id"
	"$BIN" agent --nodes "$NODES" --run-id "$id" --client-id "$CLIENT" --data-dir "$RUNS" \
		--mode "$MODE" --rooms "$ROOMS" --users-per-room "$users" --freq "$FREQ" \
		--duration "$DURATION" --seed "$SEED" "$@" >/dev/null 2>"$dir/agent.log"
	echo "   client exit $?"
	nodetool_stats "$dir"
	if [[ $AUDIT == 1 ]]; then
		"$BIN" audit --nodes "$NODES" --run-dir "$dir" >/dev/null 2>"$dir/audit.log"
		echo "   audit exit $?"
	fi
	dirs+=("$dir")
	sleep "$PAUSE"
}

run_one baseline "$BASE_USERS" "$@"
for u in $SWEEP; do
	run_one "users-$u" "$u" "$@"
done

echo
"$BIN" table --csv "$RUNS/stress-$stamp.csv" --md "$RUNS/stress-$stamp.md" "${dirs[@]}"
echo
echo "table: $RUNS/stress-$stamp.md and .csv"
