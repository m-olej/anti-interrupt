package telemetry

import (
	"context"
	"errors"
	"fmt"

	"github.com/gocql/gocql"
)

// InsertCQL is the only telemetry write. TTL bounds retention without client
// deletes (A1); the natural key makes it idempotent.
const InsertCQL = `INSERT INTO audio_telemetry (room_id, minute_bucket, frame_ts, user_id, event_category) VALUES (?, ?, ?, ?, ?) USING TTL 600`

// SelectBucketCQL reads one partition, newest first (PROJECT.md §5.4).
const SelectBucketCQL = `SELECT room_id, minute_bucket, frame_ts, user_id, event_category FROM audio_telemetry WHERE room_id = ? AND minute_bucket = ?`

// CassandraStore writes frames to audio_telemetry. A batch handed to it is
// split by partition and each partition is written as one UNLOGGED batch, so
// no batch spans partitions (multi-partition batches load the coordinator and
// buy nothing for idempotent rows). Driver retries are disabled: the Writer
// owns retries so it can count them.
type CassandraStore struct {
	Session     *gocql.Session
	Consistency gocql.Consistency // ONE or QUORUM, recorded in the run manifest
}

var noRetry = &gocql.SimpleRetryPolicy{NumRetries: 0}

// WriteFrames implements Store.
func (s *CassandraStore) WriteFrames(ctx context.Context, frames []Frame) error {
	if s.Session == nil {
		return errors.New("telemetry: nil session")
	}
	var errs []error
	for key, group := range groupByPartition(frames) {
		b := s.Session.BatchWithContext(ctx, gocql.UnloggedBatch)
		b.SetConsistency(s.Consistency)
		b.RetryPolicy(noRetry)
		for _, f := range group {
			b.Query(InsertCQL, f.RoomID, key.Bucket, f.TS, f.UserID, string(f.Category))
		}
		for i := range b.Entries {
			b.Entries[i].Idempotent = true
		}
		if err := b.Exec(); err != nil {
			errs = append(errs, fmt.Errorf("partition %s/%s: %w", key.RoomID, key.Bucket, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	return errors.Join(errs...)
}

// ReadBucket returns every live frame of one partition. Intended for tests and
// verification, not for the hot path.
func (s *CassandraStore) ReadBucket(ctx context.Context, room, bucket string) ([]Frame, error) {
	iter := s.Session.Query(SelectBucketCQL, room, bucket).WithContext(ctx).
		Consistency(s.Consistency).Iter()
	var out []Frame
	var f Frame
	var b, cat string
	for iter.Scan(&f.RoomID, &b, &f.TS, &f.UserID, &cat) {
		f.Category = Category(cat)
		out = append(out, f)
	}
	return out, iter.Close()
}

// groupByPartition splits frames by (room_id, minute_bucket), preserving order
// within each partition.
func groupByPartition(frames []Frame) map[PartitionKey][]Frame {
	groups := make(map[PartitionKey][]Frame, 4)
	for _, f := range frames {
		k := f.Partition()
		groups[k] = append(groups[k], f)
	}
	return groups
}
