package cassandra

import (
	"anti-interrupt/internal/config"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"
)

// Use single session with the same core config for all requests
func NewSession(cfg config.CassandraConfig) (gocqlx.Session, error) {
	
	// Start from gocql's defaults (timeouts, reconnection and retry policies); a bare
	// ClusterConfig literal fails validation ("InitialReconnectionPolicy is nil").
	connConfig := gocql.NewCluster(cfg.Nodes...) // Cluster address(es)
	connConfig.Keyspace = cfg.Keyspace
	// TokenAware -> when using preparedStatements requests go directly to the assigned node,
	// 				 as opposed to being load_balanced by the coordinator (telemetry hot path optimization)
	// RoundRobin -> Fallback, when using custom queries (avoid) that don't include the routing key
	connConfig.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	connConfig.NumConns = 4               // 4 sockets per cassandra node
	connConfig.MaxRequestsPerConn = 32768 // Sender buffer depth for each socket (default value)

	sess, err := gocqlx.WrapSession(connConfig.CreateSession())
	return sess, err
}
