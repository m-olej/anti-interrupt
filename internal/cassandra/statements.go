package cassandra

// All prepared statements go here as variables
import "github.com/scylladb/gocqlx/v3/qb"

// SELECT id, name FROM users WHERE id = ? ALLOW FILTERING
var TestStmt, TestParams = qb.Select("").
	Columns("id", "name").
	Where(qb.Eq("id")).
	AllowFiltering().
	ToCql()

// ---- Floor control (floor_claims, floor_heartbeats) ----

var claimColumns = []string{"room_id", "turn_seq", "priority_tier", "claim_ts", "user_id", "claim_status"}

// INSERT INTO floor_claims (room_id,turn_seq,priority_tier,claim_ts,user_id,claim_status) VALUES (?,?,?,?,?,?)
var InsertClaimStmt, InsertClaimNames = qb.Insert("floor_claims").
	Columns(claimColumns...).
	ToCql()

// SELECT ... FROM floor_claims WHERE room_id=? LIMIT 1
// Clustering order (turn_seq DESC, tier ASC, claim_ts ASC, user_id ASC) makes this
// index 0 of the latest turn.
var LatestClaimStmt, LatestClaimNames = qb.Select("floor_claims").
	Columns(claimColumns...).
	Where(qb.Eq("room_id")).
	Limit(1).
	ToCql()

// SELECT ... FROM floor_claims WHERE room_id=? AND turn_seq=? LIMIT ?
var TurnClaimsStmt, TurnClaimsNames = qb.Select("floor_claims").
	Columns(claimColumns...).
	Where(qb.Eq("room_id"), qb.Eq("turn_seq")).
	LimitNamed("limit").
	ToCql()

// UPDATE floor_claims SET claim_status=? WHERE room_id=? AND turn_seq=? AND priority_tier=? AND claim_ts=? AND user_id=?
var UpdateClaimStatusStmt, UpdateClaimStatusNames = qb.Update("floor_claims").
	Set("claim_status").
	Where(qb.Eq("room_id"), qb.Eq("turn_seq"), qb.Eq("priority_tier"), qb.Eq("claim_ts"), qb.Eq("user_id")).
	ToCql()

// SELECT user_id FROM floor_heartbeats WHERE room_id=? AND turn_seq=? LIMIT 1
var HeartbeatLiveStmt, HeartbeatLiveNames = qb.Select("floor_heartbeats").
	Columns("user_id").
	Where(qb.Eq("room_id"), qb.Eq("turn_seq")).
	Limit(1).
	ToCql()

// INSERT INTO floor_heartbeats (room_id,turn_seq,user_id,seen_at) VALUES (?,?,?,?) USING TTL ?
// There is intentionally no delete statement for this table: rows leave by TTL only.
var HeartbeatInsertStmt, HeartbeatInsertNames = qb.Insert("floor_heartbeats").
	Columns("room_id", "turn_seq", "user_id", "seen_at").
	TTLNamed("_ttl").
	ToCql()

// FloorStatements lists every floor-control statement, for the static no-LWT /
// no-DELETE / no-ALLOW FILTERING check.
var FloorStatements = []string{
	InsertClaimStmt, LatestClaimStmt, TurnClaimsStmt, UpdateClaimStatusStmt, HeartbeatLiveStmt, HeartbeatInsertStmt,
}
