package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/gocql/gocql"

	"anti-interrupt/internal/arbiter"
	"anti-interrupt/internal/cassandra"
	"anti-interrupt/internal/config"
	"anti-interrupt/internal/runtime"
	"anti-interrupt/internal/telemetry"
)

// floorOpTimeout bounds each floor-control request (claim insert, read-back,
// status write); the arbiter's stabilization window is separate.
const floorOpTimeout = time.Second

// runOneShot executes a single participant run against the cluster, prints the
// summary as JSON on stdout and writes it under <data-dir>/<run_id>/<client_id>/.
func runOneShot(ctx context.Context, log *slog.Logger, cfg config.RunConfig, cassCfg config.CassandraConfig) error {
	if cfg.ClientId == "" {
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "client"
		}
		cfg.ClientId = host
	}

	sess, err := cassandra.NewSession(cassCfg)
	if err != nil {
		return fmt.Errorf("connect to cassandra %v: %w", cassCfg.Nodes, err)
	}
	defer sess.Close()

	hcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	version, err := cassandra.HealthCheck(hcCtx, sess.Session)
	cancel()
	if err != nil {
		return err
	}
	log.Info("Connected to Cassandra", "nodes", cassCfg.Nodes, "release_version", version)

	cl, err := gocql.ParseConsistencyWrapper(cfg.TelemetryCl)
	if err != nil {
		return err
	}
	deps := runtime.Deps{
		Telemetry:  &telemetry.CassandraStore{Session: sess.Session, Consistency: cl},
		Floor:      arbiter.NewCassandraStore(sess, floorOpTimeout),
		Heartbeats: cassandra.NewHeartbeatStore(sess),
		Accounting: cassandra.NewAccountingStore(sess.Session),
	}

	sum, err := runtime.Run(ctx, cfg, deps, log)
	if err != nil {
		return err
	}

	if cfg.DataDir != "" {
		dir, err := runtime.WriteArtifacts(cfg.DataDir, sum)
		if err != nil {
			log.Error("Writing run artifacts failed", "error", err)
		} else {
			log.Info("Run artifacts written", "dir", dir)
		}
	}

	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	if err := out.Encode(sum); err != nil {
		return err
	}
	if sum.Correctness.MultiWinnerTurns > 0 {
		return fmt.Errorf("correctness violation: %d turns had more than one winner", sum.Correctness.MultiWinnerTurns)
	}
	return nil
}
