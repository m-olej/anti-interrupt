package cassandra

import (
	"strings"
	"testing"
)

// A2/A3 guard: the floor-control path must not use LWT, DELETE or ALLOW FILTERING.
func TestFloorStatementsAvoidForbiddenCQL(t *testing.T) {
	forbidden := []string{"DELETE", " IF ", "IF NOT EXISTS", "IF EXISTS", "SERIAL", "ALLOW FILTERING"}
	for _, stmt := range FloorStatements {
		up := strings.ToUpper(stmt) + " "
		for _, f := range forbidden {
			if strings.Contains(up, f) {
				t.Errorf("statement %q contains forbidden %q", stmt, f)
			}
		}
	}
}

func TestFloorStatementsShape(t *testing.T) {
	cases := map[string]string{
		InsertClaimStmt:       "INSERT INTO floor_claims (room_id,turn_seq,priority_tier,claim_ts,user_id,claim_status) VALUES (?,?,?,?,?,?) ",
		LatestClaimStmt:       "SELECT room_id,turn_seq,priority_tier,claim_ts,user_id,claim_status FROM floor_claims WHERE room_id=? LIMIT 1 ",
		TurnClaimsStmt:        "SELECT room_id,turn_seq,priority_tier,claim_ts,user_id,claim_status FROM floor_claims WHERE room_id=? AND turn_seq=? LIMIT ? ",
		UpdateClaimStatusStmt: "UPDATE floor_claims SET claim_status=? WHERE room_id=? AND turn_seq=? AND priority_tier=? AND claim_ts=? AND user_id=? ",
		HeartbeatLiveStmt:     "SELECT user_id FROM floor_heartbeats WHERE room_id=? AND turn_seq=? LIMIT 1 ",
		HeartbeatInsertStmt:   "INSERT INTO floor_heartbeats (room_id,turn_seq,user_id,seen_at) VALUES (?,?,?,?) USING TTL ? ",
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("got  %q\nwant %q", got, want)
		}
	}
	// The read-back must not reorder rows in Go or CQL: clustering order is the answer.
	if strings.Contains(TurnClaimsStmt, "ORDER BY") {
		t.Errorf("TurnClaimsStmt must rely on clustering order")
	}
}
