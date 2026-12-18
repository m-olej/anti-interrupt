package errkind

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gocql/gocql"
)

func TestOf(t *testing.T) {
	for want, errs := range map[string][]error{
		"":          {nil},
		Unavailable: {&gocql.RequestErrUnavailable{}, errors.Join(errors.New("claim"), &gocql.RequestErrUnavailable{})},
		Timeout: {&gocql.RequestErrWriteTimeout{}, &gocql.RequestErrReadTimeout{}, gocql.ErrTimeoutNoResponse,
			context.DeadlineExceeded, fmt.Errorf("verify read: %w", context.DeadlineExceeded)},
		NoHost: {gocql.ErrNoConnections, gocql.ErrHostDown},
		Other:  {errors.New("boom")},
	} {
		for _, err := range errs {
			if got := Of(err); got != want {
				t.Errorf("Of(%v) = %q, want %q", err, got, want)
			}
		}
	}
}

func TestCounts(t *testing.T) {
	var c Counts
	c.Add(nil)
	c.Add(&gocql.RequestErrUnavailable{})
	c.Add(&gocql.RequestErrUnavailable{})
	c.Add(context.DeadlineExceeded)
	c.Add(errors.New("x"))
	if got, want := c.Summary(), (Summary{Unavailable: 2, Timeout: 1, Other: 1}); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
