package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

// Precedence:
// 1. Explicit flags (cmdline)
// 2. Environment
// 4. Defaults

type Config interface {
	Validate() error
}

type TestModes int
const (
	Random TestModes = iota
	Races
	Fairness
	Skew
	Collission
	Timeout
	Audit
	Failure
	Scale
)

var testModes = map[TestModes]string{
	Random: "random",
	Races: "races",
	Fairness: "fairness",
	Skew: "skew",
	Collission: "collision",
	Timeout: "timeout",
	Audit: "audit",
	Failure: "failure",
	Scale: "scale",
}

/// Stress-test run
type RunConfig struct {
	// Identification
	RunId string		// Generated string(uuid) or provided
	ClientId string 	// defaults to hostname

	// Parameters
	Rooms int
	UserPerRoom int
	Freq int
	TestMode string // TestModes
	Duration int 		// in seconds

	// Additional parameters (have defaults)
	ClockOffset int	// in milliseconds
	Seed int64
	TelemetryCl string
	DelayMs int		// claim stabilization window (PROJECT.md §6.2)
	BatchFrames int	// telemetry batch size
	BatchMs int		// telemetry batch max wait
	DataDir string	// local artifacts (runs/<run_id>/<client>/...); empty disables
	StartAt string	// RFC3339 wall-clock start shared by all clients of a run; empty: start now
}

type AgentConfig struct {
	Address string
	Port int
	OneShot RunConfig
}

type CassandraConfig struct {
	Nodes []string
	Replication_factor int
	Keyspace string
	Reset bool
}

// Types are validated by runtime, complex parsing here
func (cass CassandraConfig) Validate() error{

	if cass.Replication_factor <= 0 {
		return fmt.Errorf("Replication factor has to be positive")
	}

	if cass.Keyspace != "anti_interrupt" {
		return fmt.Errorf("Sike, you can't change the keyspace")
	}

	if len(cass.Nodes) == 0 { return fmt.Errorf("No cassandra address provided") }
	
	for node := range cass.Nodes {
		var curr string
		var addrPair []string

		curr = cass.Nodes[node]	
		addrPair = strings.Split(curr, ":")

		if len(addrPair) != 2 {
			return fmt.Errorf("invalid nodes format: %v", cass.Nodes)
		}

		port, err := strconv.Atoi(addrPair[1]); if err != nil && port >= 1023 {
			return fmt.Errorf("invalid nodes format: %v", cass.Nodes)
		}
	}	

	return nil
}

const (
	ONESHOT = 0x1
	AGENT = 0x2
)

// If host parameter is provided, one-shot parameters are ignored
func RunMode(cfg AgentConfig) uint16 {
	if cfg.Address != "" {
		return AGENT
	} else {
		return ONESHOT
	}
}

func (srv AgentConfig) Validate() error {

	switch RunMode(srv) {
	// Validate OneShot Config
	case ONESHOT:
		return srv.OneShot.Validate()

	// Validate Agent Config
	case AGENT:
		// Host & Port variables are typechecked by cobra
	}
		
	return nil
}

// Modes the one-shot runtime cannot run yet: they need the timeout-injection
// chaos hook (US-018) and the auditor (US-050) respectively.
var unsupportedModes = map[string]string{
	"timeout": "needs injected write timeouts (US-018), not implemented yet",
	"audit":   "the audit is a separate step: run any mode, then `anti-interrupt audit --summary runs/<run_id>/summary.json`",
}

// Validate checks every field and reports all problems together.
func (runc RunConfig) Validate() error {
	var errs []error

	isValid := false
	for tm := range testModes {
		if testModes[tm] == runc.TestMode { isValid = true }
	}
	if !isValid {
		errs = append(errs, fmt.Errorf("invalid test mode: %s", runc.TestMode))
	} else if why, ok := unsupportedModes[runc.TestMode]; ok {
		errs = append(errs, fmt.Errorf("mode %s is not supported by the runtime: %s", runc.TestMode, why))
	}
	if runc.Rooms <= 0 {
		errs = append(errs, fmt.Errorf("rooms must be positive, got %d", runc.Rooms))
	}
	if runc.UserPerRoom <= 0 {
		errs = append(errs, fmt.Errorf("users-per-room must be positive, got %d", runc.UserPerRoom))
	}
	if runc.Freq <= 0 || runc.Freq > 1000 {
		errs = append(errs, fmt.Errorf("freq must be in 1..1000 Hz, got %d", runc.Freq))
	}
	if runc.Duration <= 0 {
		errs = append(errs, fmt.Errorf("duration must be positive, got %d", runc.Duration))
	}
	if runc.ClockOffset < 0 {
		errs = append(errs, fmt.Errorf("offset must be >= 0, got %d", runc.ClockOffset))
	}
	if runc.DelayMs <= 0 {
		errs = append(errs, fmt.Errorf("delay-ms must be positive, got %d", runc.DelayMs))
	}
	if runc.BatchFrames <= 0 {
		errs = append(errs, fmt.Errorf("batch-frames must be positive, got %d", runc.BatchFrames))
	}
	if runc.BatchMs <= 0 {
		errs = append(errs, fmt.Errorf("batch-ms must be positive, got %d", runc.BatchMs))
	}
	if _, err := runc.StartTime(); err != nil {
		errs = append(errs, err)
	}
	if cl, err := gocql.ParseConsistencyWrapper(runc.TelemetryCl); err != nil {
		errs = append(errs, fmt.Errorf("invalid telemetry consistency: %s", runc.TelemetryCl))
	} else if cl != gocql.One && cl != gocql.Quorum {
		errs = append(errs, fmt.Errorf("telemetry consistency must be ONE or QUORUM, got %s", runc.TelemetryCl))
	}

	return errors.Join(errs...)
}

// StartTime parses StartAt; the zero time means "start now".
func (runc RunConfig) StartTime() (time.Time, error) {
	if runc.StartAt == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, runc.StartAt)
	if err != nil {
		return time.Time{}, fmt.Errorf("start-at must be an RFC3339 time such as 2026-12-18T15:00:00Z, got %q", runc.StartAt)
	}
	return t, nil
}
