package agent

import (
	"anti-interrupt/internal/config"

	"github.com/gocql/gocql"
	"github.com/spf13/cobra"
)

func NewCommand() *cobra.Command {
	var agentCfg config.AgentConfig
	var cassCfg config.CassandraConfig
	var runCfg config.RunConfig

    cmd := &cobra.Command{
        Use:   "agent",
        Short: "Client application (oneshot or http server)",
        RunE: func(cmd *cobra.Command, _ []string) error {
            agentCfg.OneShot = runCfg
            return Run(cmd.Context(), agentCfg, cassCfg)
        },
    }

	// Required Flag: Cassandra address
	defaultnodes := make([]string, 1)
	defaultnodes[0] = "127.0.0.1:9042"
	cmd.Flags().StringSliceVar(
		&cassCfg.Nodes, "nodes", defaultnodes, 
		"Cassandra cluster node address:port pair (repeatable)",
		)
	if err := cmd.MarkFlagRequired("nodes"); err != nil { panic(err) }
	cmd.Flags().StringVar(
		&cassCfg.Keyspace, "keyspace", "anti_interrupt",
		"Cassandra keyspace of the project",
		)
	cmd.Flags().IntVar(
		&cassCfg.Replication_factor, "rf", 3,
		"Replication factor (only used by migrate; accepted here for config parity)",
		)


	// Agent server configuration
	cmd.Flags().StringVar(
		&agentCfg.Address, "host", "", 
		"Address service will run on (localhost by default)",
		)
	cmd.Flags().IntVar(
		&agentCfg.Port, "port", 1234, 
		"Port service will run on (1234 by default)",
		)	

	// One-shot configuration (required)
    cmd.Flags().IntVar(&runCfg.Rooms, "rooms", 4, "number of rooms")
    cmd.Flags().IntVar(&runCfg.UserPerRoom, "users-per-room", 10, "users per room")
    cmd.Flags().IntVar(&runCfg.Freq, "freq", 100, "events per second")
    cmd.Flags().StringVar(&runCfg.TestMode, "mode", "random", "races|fairness|random")
    cmd.Flags().IntVar(&runCfg.Duration, "duration", 15, "Duration of test (in seconds)")

	// One-shot configuration (additional)
	cmd.Flags().IntVar(&runCfg.ClockOffset, "offset", 0, "Maximum clock offset between clients (in milliseconds)")
	cmd.Flags().Int64Var(&runCfg.Seed, "seed", 0, "Pseudorandom sequence seed (0 for runtime generation)")
	cmd.Flags().StringVar(&runCfg.TelemetryCl, "telemetry_concistency", gocql.One.String(), "Telemetry consistency level (ONE or QUORUM)")
	cmd.Flags().StringVar(&runCfg.RunId, "run-id", "", "Run id (UUID); generated when empty. Pass the same one to every client of a multi-machine run")
	cmd.Flags().StringVar(&runCfg.ClientId, "client-id", "", "Client id, unique among the clients of one run; part of every user id (defaults to the hostname)")
	cmd.Flags().StringVar(&runCfg.StartAt, "start-at", "", "Shared start time (RFC3339, e.g. 2026-12-18T15:00:00Z): wait until then, so clients on several machines start together (needs NTP)")
	cmd.Flags().IntVar(&runCfg.DelayMs, "delay-ms", 25, "Claim stabilization window in milliseconds")
	cmd.Flags().IntVar(&runCfg.BatchFrames, "batch-frames", 10, "Telemetry frames per batch (flush on size)")
	cmd.Flags().IntVar(&runCfg.BatchMs, "batch-ms", 25, "Telemetry batch max wait in milliseconds (flush on time)")
	cmd.Flags().StringVar(&runCfg.DataDir, "data-dir", "./runs", "Directory for local run artifacts (empty disables)")

    return cmd
}
