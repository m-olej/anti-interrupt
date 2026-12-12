package schema

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/scylladb/gocqlx/v3"
	"github.com/scylladb/gocqlx/v3/migrate"

	"anti-interrupt/cql"
)


func runMigration(session gocqlx.Session) error {

	pending, err := migrate.Pending(context.Background(), session, cql.Migrations); if err != nil {
		slog.Error("Pending migration error:", "error", err);
		return err
	}

	migrations := len(pending)
	if  migrations != 0 {
		slog.Info(fmt.Sprintf("Applying %d migrations", migrations))
		if err := migrate.FromFS(context.Background(), session, cql.Migrations); err != nil {
			slog.Error("Migration error:", "error", err)
			return err
		}
		slog.Info("Migrations completed")
	} 

	return nil
}

// migratedTables lists every table the cql/ migrations create, plus the
// migration bookkeeping table. migrate --clean drops all of them;
// TestMigratedTablesCoverMigrations keeps the list in step with cql/.
var migratedTables = []string{
	"gocqlx_migrate",
	"audio_telemetry",
	"floor_claims",
	"completed_speech_turns",
	"room_call_counters",
	"floor_heartbeats",
	"speaker_profiles",
	"active_room_by_user",
	"room_active_state",
	"room_active_state_naive",
}

func truncKeyspace(session gocqlx.Session) error {
	for _, table := range migratedTables {
		stmt := "DROP TABLE IF EXISTS " + table
		if err := session.ExecStmt(stmt); err != nil {
			return fmt.Errorf("failed to execute %q: %w", stmt, err)
		}
	}
	return nil
}
