// Package errkind sorts Cassandra request errors into the few kinds a fault
// run cares about (PROJECT.md §9 `failure`): Unavailable (not enough replicas
// alive for the consistency level, e.g. QUORUM with 2 of 3 nodes down),
// timeouts (coordinator or client side), no connection to any host, other.
package errkind

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/gocql/gocql"
)

// Kinds, as they appear in run summaries.
const (
	Unavailable = "unavailable"
	Timeout     = "timeout"
	NoHost      = "no_host"
	Other       = "other"
)

// Of returns the kind of err; nil has no kind ("").
func Of(err error) string {
	var (
		unavailable *gocql.RequestErrUnavailable
		writeTO     *gocql.RequestErrWriteTimeout
		readTO      *gocql.RequestErrReadTimeout
	)
	switch {
	case err == nil:
		return ""
	case errors.As(err, &unavailable):
		return Unavailable
	case errors.As(err, &writeTO), errors.As(err, &readTO),
		errors.Is(err, gocql.ErrTimeoutNoResponse), errors.Is(err, context.DeadlineExceeded):
		return Timeout
	case errors.Is(err, gocql.ErrNoConnections), errors.Is(err, gocql.ErrHostDown),
		errors.Is(err, gocql.ErrConnectionClosed):
		return NoHost
	default:
		return Other
	}
}

// Counts tallies errors by kind; safe for concurrent use.
type Counts struct {
	unavailable, timeout, noHost, other atomic.Int64
}

// Add counts err under its kind; nil is ignored.
func (c *Counts) Add(err error) {
	switch Of(err) {
	case Unavailable:
		c.unavailable.Add(1)
	case Timeout:
		c.timeout.Add(1)
	case NoHost:
		c.noHost.Add(1)
	case Other:
		c.other.Add(1)
	}
}

// Summary is the JSON view of Counts.
type Summary struct {
	Unavailable int64 `json:"unavailable"`
	Timeout     int64 `json:"timeout"`
	NoHost      int64 `json:"no_host"`
	Other       int64 `json:"other"`
}

// Summary returns the current counts.
func (c *Counts) Summary() Summary {
	return Summary{
		Unavailable: c.unavailable.Load(), Timeout: c.timeout.Load(),
		NoHost: c.noHost.Load(), Other: c.other.Load(),
	}
}
