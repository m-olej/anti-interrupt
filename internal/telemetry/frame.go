// Package telemetry implements the A1 data path from PROJECT.md §4 and §6.1:
// deterministic generation of categorical frames, a bounded size-or-time
// batcher, retrying idempotent writes with TTL, and ingest metrics.
//
// The package has no HTTP or cobra imports. Storage is reached only through
// the Store interface, so everything except CassandraStore is testable with a
// fake.
package telemetry

import (
	"fmt"
	"time"
)

// Category is the canonical categorical payload of a frame (PROJECT.md §3.2).
type Category string

const (
	Active  Category = "A" // active speech
	Silence Category = "S" // silence
	Thud    Category = "T" // background thud
)

// Valid reports whether c is one of the three canonical categories.
func (c Category) Valid() bool {
	return c == Active || c == Silence || c == Thud
}

// MinuteBucketLayout is the text format of audio_telemetry.minute_bucket.
const MinuteBucketLayout = "2006-01-02T15:04"

// TTL is the retention of a telemetry row, applied with USING TTL.
const TTL = 600 * time.Second

// Frame is one immutable row of audio_telemetry.
type Frame struct {
	RoomID   string
	UserID   string
	TS       time.Time // client time, millisecond precision (CQL timestamp)
	Category Category
}

// MinuteBucket derives the partition bucket from the UTC minute of ts.
// It never looks at the local wall clock or time zone.
func MinuteBucket(ts time.Time) string {
	return ts.UTC().Format(MinuteBucketLayout)
}

// Bucket returns the frame's partition bucket.
func (f Frame) Bucket() string { return MinuteBucket(f.TS) }

// PartitionKey identifies the audio_telemetry partition a frame lands in.
type PartitionKey struct {
	RoomID string
	Bucket string
}

// Partition returns the frame's partition key.
func (f Frame) Partition() PartitionKey {
	return PartitionKey{RoomID: f.RoomID, Bucket: f.Bucket()}
}

// Validate checks the fields the schema needs. It is cheap and is meant for
// tests and the store boundary, not for every frame in the hot path.
func (f Frame) Validate() error {
	switch {
	case f.RoomID == "":
		return fmt.Errorf("telemetry: empty room_id")
	case f.UserID == "":
		return fmt.Errorf("telemetry: empty user_id")
	case f.TS.IsZero():
		return fmt.Errorf("telemetry: zero frame_ts")
	case !f.Category.Valid():
		return fmt.Errorf("telemetry: invalid category %q", f.Category)
	}
	return nil
}
