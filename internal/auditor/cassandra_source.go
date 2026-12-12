package auditor

import (
	"context"
	"time"

	"github.com/gocql/gocql"
)

const (
	telemetryRangeCQL = `SELECT token(room_id, minute_bucket), room_id, minute_bucket, frame_ts, user_id
FROM audio_telemetry
WHERE token(room_id, minute_bucket) >= ? AND token(room_id, minute_bucket) <= ?
LIMIT ?`
	telemetryPartitionCQL = `SELECT token(room_id, minute_bucket), room_id, minute_bucket, frame_ts, user_id
FROM audio_telemetry
WHERE token(room_id, minute_bucket) = ?`
)

// CassandraSource reads audio_telemetry by token range. It is a read-only diagnostic path:
// no ALLOW FILTERING, no writes.
type CassandraSource struct {
	Session     *gocql.Session
	Consistency gocql.Consistency // default QUORUM
	// Timeout per page; default 5 s. Token scans are heavier than domain reads.
	Timeout time.Duration
}

// Fetch implements PageSource.
func (c *CassandraSource) Fetch(ctx context.Context, q PageQuery) (Page, error) {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	cl := c.Consistency
	if cl == 0 { // gocql.Any is 0 and never valid for reads
		cl = gocql.Quorum
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var query *gocql.Query
	if q.Drain {
		query = c.Session.Query(telemetryPartitionCQL, q.From).PageState(q.PagingState)
	} else {
		query = c.Session.Query(telemetryRangeCQL, q.From, q.To, q.Limit)
	}
	query = query.WithContext(ctx).Consistency(cl).Idempotent(true).PageSize(q.Limit)

	iter := query.Iter()
	page := Page{Rows: make([]Row, 0, q.Limit)}
	var (
		tok          int64
		room, bucket string
		ts           time.Time
		user         string
	)
	// Read only the first driver page: one PageQuery maps to one round trip.
	for n := 0; n < q.Limit && iter.Scan(&tok, &room, &bucket, &ts, &user); n++ {
		page.Rows = append(page.Rows, Row{Token: tok, Key: FrameKey{
			RoomID: room, MinuteBucket: bucket, FrameTS: ts.UnixMicro(), UserID: user,
		}})
	}
	if q.Drain {
		page.PagingState = append([]byte(nil), iter.PageState()...)
	}
	if err := iter.Close(); err != nil {
		return Page{}, err
	}
	return page, nil
}
