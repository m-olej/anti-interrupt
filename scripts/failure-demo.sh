#!/usr/bin/env bash
# Fault-tolerance demo (PROJECT.md §9, mode `failure`): run one client against the
# docker compose cluster, inject a fault mid-run, undo it, then audit the run.
#
#   scripts/failure-demo.sh one-down   [extra agent flags]   # docker stop cass2, later docker start
#   scripts/failure-demo.sh two-down   [extra agent flags]   # stop cass2 and cass3: QUORUM is lost
#   scripts/failure-demo.sh netem      [extra agent flags]   # delay + loss on cass2 (tc netem)
#
# Environment (defaults in brackets):
#   BIN [./anti-interrupt]   NODES [127.0.0.1:9042]   RUNS [./runs]
#   DURATION [60] seconds of run, FAULT_AT [15] and RECOVER_AT [40] seconds after the start
#   MODE [races]   ROOMS [4]   USERS [10]   FREQ [100]
#   NETEM ["delay 200ms 50ms loss 5%"]   NETEM_IMAGE [nicolaka/netshoot]: an image with `tc`,
#     run in cass2's network namespace (the cassandra image has no tc)
#
# Artifacts, all in $RUNS/<run_id>/:
#   failure-<scenario>/summary.json   client summary (errors counted by kind in floor/telemetry)
#   agent.log                         client log
#   faults.ndjson                     one line per event: run start, fault, recovery, cluster healthy
#   nodetool-*.txt                    `nodetool status` before, during the fault and after recovery
#   audit-early.json, audit-early.log audit right after the nodes are back, before hints are replayed:
#                                     frames acked at ONE while replicas were down can be missing
#                                     from QUORUM reads here (W + R <= RF); skip with EARLY_AUDIT=0
#   audit.json, audit.log             audit once no node has pending hints (exit codes in faults.ndjson)
#
# The contact point (NODES, cass1) is never stopped: the client keeps its connection and the
# driver discovers the other nodes again when they come back.
set -uo pipefail

scenario=${1:-}
case "$scenario" in
one-down) victims=(cass2) ;;
two-down) victims=(cass2 cass3) ;;
netem) victims=(cass2) ;;
*)
	sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'
	exit 2
	;;
esac
shift

BIN=${BIN:-./anti-interrupt}
NODES=${NODES:-127.0.0.1:9042}
RUNS=${RUNS:-./runs}
DURATION=${DURATION:-60}
FAULT_AT=${FAULT_AT:-15}
RECOVER_AT=${RECOVER_AT:-40}
MODE=${MODE:-races}
ROOMS=${ROOMS:-4}
USERS=${USERS:-10}
FREQ=${FREQ:-100}
NETEM=${NETEM:-delay 200ms 50ms loss 5%}
NETEM_IMAGE=${NETEM_IMAGE:-nicolaka/netshoot}
EARLY_AUDIT=${EARLY_AUDIT:-1}

if ((FAULT_AT >= RECOVER_AT || RECOVER_AT >= DURATION)); then
	echo "need FAULT_AT < RECOVER_AT < DURATION (got $FAULT_AT, $RECOVER_AT, $DURATION)" >&2
	exit 2
fi
[[ -x $BIN ]] || {
	echo "$BIN not found: run make build (or set BIN)" >&2
	exit 2
}

now() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }
event() { # event <name> [json fields...]
	local extra=${2:+, $2}
	printf '{"at": "%s", "event": "%s", "scenario": "%s"%s}\n' "$(now)" "$1" "$scenario" "$extra" | tee -a "$dir/faults.ndjson"
}
up_nodes() { docker exec cass1 nodetool status 2>/dev/null | grep -c '^UN' || true; }
wait_healthy() { # wait until all 3 nodes are Up/Normal, at most $1 seconds
	local deadline=$((SECONDS + $1))
	while ((SECONDS < deadline)); do
		[[ $(up_nodes) -ge 3 ]] && return 0
		sleep 2
	done
	return 1
}
snapshot() { docker exec cass1 nodetool status >"$dir/nodetool-$1.txt" 2>&1 || true; }
hints_pending() { # true while any node still holds hints for another
	local n
	for n in cass1 cass2 cass3; do
		docker exec "$n" nodetool listpendinghints 2>/dev/null | grep -q 'does not have any pending hints' || return 0
	done
	return 1
}
audit() { # audit <name>: writes $dir/<name>.json and .log, returns the exit code
	"$BIN" audit --nodes "$NODES" --run-dir "$dir" --out "$dir/$1.json" >/dev/null 2>"$dir/$1.log"
}

if ! wait_healthy 5; then
	echo "cluster is not healthy (3 x UN in nodetool status): docker compose up -d --wait" >&2
	exit 1
fi

run_id=$(cat /proc/sys/kernel/random/uuid)
client=failure-$scenario
dir=$RUNS/$run_id
mkdir -p "$dir"
start_at=$(date -u -d '+3 seconds' +%Y-%m-%dT%H:%M:%SZ)
echo "run $run_id, scenario $scenario, artifacts in $dir"
snapshot before

"$BIN" agent --nodes "$NODES" --run-id "$run_id" --client-id "$client" --start-at "$start_at" \
	--data-dir "$RUNS" --mode "$MODE" --rooms "$ROOMS" --users-per-room "$USERS" --freq "$FREQ" \
	--duration "$DURATION" "$@" >"$dir/agent.out" 2>"$dir/agent.log" &
agent=$!

# Times are measured from the shared start the client waits for.
sleep_until() { local t=$(($(date -d "$start_at" +%s) + $1)); sleep $((t - $(date +%s) > 0 ? t - $(date +%s) : 0)); }
sleep_until 0
event run_start "\"run_id\": \"$run_id\", \"duration_s\": $DURATION, \"mode\": \"$MODE\""

sleep_until "$FAULT_AT"
case "$scenario" in
netem)
	docker run --rm --net "container:cass2" --cap-add NET_ADMIN "$NETEM_IMAGE" tc qdisc add dev eth0 root netem $NETEM
	event fault "\"nodes\": [\"cass2\"], \"netem\": \"$NETEM\""
	;;
*)
	docker stop -t 0 "${victims[@]}" >/dev/null
	event fault "\"nodes\": [$(printf '"%s",' "${victims[@]}" | sed 's/,$//')], \"action\": \"docker stop\""
	;;
esac
sleep 3
snapshot fault

sleep_until "$RECOVER_AT"
case "$scenario" in
netem)
	docker run --rm --net "container:cass2" --cap-add NET_ADMIN "$NETEM_IMAGE" tc qdisc del dev eth0 root
	event recover "\"nodes\": [\"cass2\"], \"netem\": \"removed\""
	;;
*)
	docker start "${victims[@]}" >/dev/null
	event recover "\"nodes\": [$(printf '"%s",' "${victims[@]}" | sed 's/,$//')], \"action\": \"docker start\""
	;;
esac

wait "$agent"
agent_rc=$?
event run_end "\"agent_exit\": $agent_rc"

echo "waiting for all nodes to be Up/Normal again (up to 5 min)..."
if wait_healthy 300; then
	event cluster_healthy
else
	event cluster_not_healthy
fi
snapshot after

if [[ $EARLY_AUDIT == 1 ]]; then
	audit audit-early
	event audit_early_done "\"audit_exit\": $?"
fi

echo "waiting for hinted handoff to finish (up to 5 min)..."
waited=$SECONDS
while hints_pending && ((SECONDS - waited < 300)); do sleep 5; done
if hints_pending; then
	event hints_pending "\"waited_s\": $((SECONDS - waited))"
else
	event hints_drained "\"waited_s\": $((SECONDS - waited))"
fi

audit audit
audit_rc=$?
event audit_done "\"audit_exit\": $audit_rc"

echo
echo "client exit $agent_rc, audit exit $audit_rc"
grep -E '"(acked|failed|dropped_queue|attempts|wins|errors|multi_winner_turns|unavailable|timeout|no_host|other)"' \
	"$dir/$client/summary.json" 2>/dev/null | sed "s#$dir/##"
grep -E '"(ok|verdict|missing|multiple_winners|applied_after_err)"' "$dir"/audit-early.json "$dir/audit.json" 2>/dev/null | sed "s#$dir/##"
