// Package clickhouse is ReasonR's analytics store on ClickHouse (compiler
// plan 0047): a database per tenant, so a tenant's BI user reaches only its
// own, and in it one wide table of every event of every type (D1) — the
// row's own columns, then a column per field of each type's events,
// <Type>/<field> (the dots of a type's or a value's path as slashes: a
// dotted array column would be a part of a Nested structure), empty for the
// other events. It keeps no entity rows: it
// is the store of analytics: in engine.yaml.
//
//	stores:
//	  main:      { type: postgres, dsn: "postgres://app@db/main" }
//	  analytics: { type: clickhouse, addr: "ch:9000", user: reasonr, password_env: CH_PASSWORD }
//
// addr_env names the variable that holds the address instead (a deployment's).
//
// On a cluster of copies of one data set, cluster names it in the servers'
// remote_servers: the tenants' databases are made on every server with the
// engines of copies the server has — a database engine and its MergeTree
// tables' engines of one prefix (engine_prefix sets it) — so their tables'
// changes and rows go to each.
//
//	analytics: { type: clickhouse, addr: "ch-0:9000,ch-1:9000,ch-2:9000", cluster: reasonr }
//
//	analytics: analytics
package clickhouse

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/registry"
)

// Store is the analytics on a ClickHouse server.
type Store struct {
	conn driver.Conn
	// cluster names the servers' cluster; "" — one server.
	cluster string
	// prefix is the cluster's engines' prefix.
	prefix string
	// zstd is the ZSTD level of the columns' codecs by kind (compression:
	// zstd(n), compiler plan 0052, P6); 0 — the server's default, LZ4.
	zstd int
}

var _ port.AnalyticsStore = (*Store)(nil)

// New returns a store over a connection to one server.
func New(conn driver.Conn) *Store { return &Store{conn: conn} }

// Options are a store's connection.
type Options struct {
	Addrs          []string // the native protocol's addresses
	User, Password string
	// Cluster names the cluster of copies in the servers' remote_servers;
	// EnginePrefix the prefix of its engines of copies — by default the
	// one the server has.
	Cluster, EnginePrefix string
	// Compression is the columns' compression: "lz4" (the server's
	// default), or "zstd(1)" … "zstd(9)": a codec by the column's kind
	// with ZSTD at that level (plan 0052, P6); "" — DefaultCompression.
	Compression string
}

// DefaultCompression is the compression of a store that names none: the
// measurement of plan 0052 §4 kept LZ4 — on 100 million events ZSTD and the
// codecs by kind took no less disk (a unique id's text is most of a row)
// and read the year's page 6–10 % slower.
const DefaultCompression = "lz4"

// zstdLevel reads a compression setting: 0 for lz4.
func zstdLevel(c string) (int, error) {
	if c == "" {
		c = DefaultCompression
	}
	if c == "lz4" {
		return 0, nil
	}
	var n int
	if _, err := fmt.Sscanf(c, "zstd(%d)", &n); err != nil || n < 1 || n > 9 || fmt.Sprintf("zstd(%d)", n) != c {
		return 0, fmt.Errorf("clickhouse: compression %q: lz4, or zstd(1) to zstd(9)", c)
	}
	return n, nil
}

// Open connects to a server: its native protocol's addresses, the user and
// its password.
func Open(addrs []string, user, password string) (*Store, error) {
	return OpenWith(Options{Addrs: addrs, User: user, Password: password})
}

// OpenWith connects to a server or a cluster.
func OpenWith(o Options) (*Store, error) {
	if o.Cluster == "" && o.EnginePrefix != "" {
		return nil, errors.New("clickhouse: engine_prefix is a cluster's: set cluster")
	}
	level, err := zstdLevel(o.Compression)
	if err != nil {
		return nil, err
	}
	settings := clickhouse.Settings{
		// The databases spill a large group or sort to disk instead of
		// failing (§4 of plan 0047).
		"max_bytes_before_external_group_by": 1 << 30,
		"max_bytes_before_external_sort":     1 << 30,
		// A batch is one synchronous block: its deduplication token
		// makes a repeat a no-op. Asynchronous inserts, on by default
		// in newer servers, skip the token and wait for a flush.
		"async_insert": 0,
	}
	if o.Cluster != "" {
		// A database's or a table's change waits for the servers that
		// answer; a lost one takes it from the cluster's log when back.
		settings["distributed_ddl_output_mode"] = "throw_only_active"
	}
	open := func() (driver.Conn, error) {
		conn, err := clickhouse.Open(&clickhouse.Options{
			Addr: o.Addrs,
			Auth: clickhouse.Auth{Username: o.User, Password: o.Password},
			// The first server that answers takes every query, the next
			// one when it is lost.
			ConnOpenStrategy: clickhouse.ConnOpenInOrder,
			Settings:         settings,
		})
		if err != nil {
			return nil, fmt.Errorf("clickhouse: %w", err)
		}
		if err := conn.Ping(context.Background()); err != nil {
			return nil, fmt.Errorf("clickhouse: %w", err)
		}
		return conn, nil
	}
	conn, err := open()
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	if o.Cluster != "" {
		var n uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM system.clusters WHERE cluster = ?", o.Cluster).Scan(&n); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("clickhouse: the cluster %s: %w", o.Cluster, err)
		}
		if n > 1 {
			// A block is written when most servers have it, one after
			// another in a table, and a read sees every such block: the
			// applied position read after a server is lost is not behind
			// its rows. A cluster of one server (a restore's) waits for no
			// quorum: it would wait for ever.
			settings["insert_quorum"] = "auto"
			settings["insert_quorum_parallel"] = 0
			settings["select_sequential_consistency"] = 1
			_ = conn.Close()
			if conn, err = open(); err != nil {
				return nil, err
			}
		}
	}
	s := &Store{conn: conn, cluster: o.Cluster, prefix: o.EnginePrefix, zstd: level}
	var cerr error
	switch {
	case s.cluster == "":
		cerr = s.checkTokens(ctx)
	case s.prefix == "":
		s.prefix, cerr = copiesPrefix(ctx, conn)
	}
	if cerr != nil {
		_ = conn.Close()
		return nil, cerr
	}
	return s, nil
}

// copiesPrefix is the prefix of the server's engines of copies: a table
// engine that keeps its rows on every server, named the prefix and
// MergeTree, and a database engine of the prefix alone — the shortest
// such, as a server names them.
func copiesPrefix(ctx context.Context, conn driver.Conn) (string, error) {
	var prefix string
	err := conn.QueryRow(ctx, `SELECT substring(name, 1, length(name) - 9) AS p FROM system.table_engines
		WHERE supports_replication AND endsWith(name, 'MergeTree') AND p IN (SELECT name FROM system.database_engines)
		ORDER BY length(name) LIMIT 1`).Scan(&prefix)
	if err != nil || prefix == "" {
		return "", fmt.Errorf("clickhouse: the server has no engines that keep a table on every server of a cluster: %v", err)
	}
	return prefix, nil
}

// checkTokens tells that one server drops a block repeated with its
// deduplication token: a table keeps no tokens unless the server's
// merge_tree settings give it a window (reasonr-deploy's clickhouse does),
// and without one a batch retried after a failure counts twice. A cluster's
// tables keep them by default.
func (s *Store) checkTokens(ctx context.Context) error {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return err
	}
	db := ident("reasonr_check_" + hex.EncodeToString(b[:]))
	defer func() { _ = s.conn.Exec(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db+" SYNC") }()
	for _, q := range []string{
		"CREATE DATABASE " + db,
		"CREATE TABLE " + db + ".blocks (n UInt8) ENGINE = MergeTree ORDER BY n",
	} {
		if err := s.conn.Exec(ctx, q); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	tctx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"insert_deduplication_token": "check"}))
	for range 2 {
		if err := s.conn.Exec(tctx, "INSERT INTO "+db+".blocks VALUES (1)"); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	var n uint64
	if err := s.conn.QueryRow(ctx, "SELECT count() FROM "+db+".blocks").Scan(&n); err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	if n != 1 {
		return errors.New("clickhouse: the server keeps no deduplication tokens of a table's blocks, so a retried batch would count twice: " +
			"give its merge_tree settings a deduplication window of 10000 blocks (the engine's docs, Stores: ClickHouse)")
	}
	return nil
}

// onCluster runs a database's or a user's change on every server.
func (s *Store) onCluster() string {
	if s.cluster == "" {
		return ""
	}
	return " ON CLUSTER " + ident(s.cluster)
}

// createDatabase makes a database, on a cluster on every server with the
// engine that keeps its tables' changes on each.
func (s *Store) createDatabase(db string) string {
	q := "CREATE DATABASE IF NOT EXISTS " + db + s.onCluster()
	if s.prefix != "" {
		q += " ENGINE = " + s.prefix
	}
	return q
}

// engine is a table's engine: on a cluster, its kind that keeps the rows on
// every server.
func (s *Store) engine(e string) string { return s.prefix + e }

// Close closes the connections.
func (s *Store) Close() error { return s.conn.Close() }

// Ping answers whether the server can be reached now (port.Pinger).
func (s *Store) Ping(ctx context.Context) error { return s.conn.Ping(ctx) }

func init() {
	registry.RegisterStore("clickhouse", func(n *port.Node, _ registry.Deps) (any, error) {
		if err := n.Only("type", "addr", "addr_env", "user", "password", "password_env", "cluster", "engine_prefix", "compression"); err != nil {
			return nil, err
		}
		addr, err := n.String("addr", "")
		if err != nil {
			return nil, err
		}
		// A deployment gives the address in the environment, as a
		// PostgreSQL store its dsn_env.
		if env, _ := n.String("addr_env", ""); addr == "" && env != "" {
			addr = os.Getenv(env)
		}
		if addr == "" {
			return nil, fmt.Errorf("clickhouse: set addr, host:9000 (several: a,b), or addr_env")
		}
		user, err := n.String("user", "default")
		if err != nil {
			return nil, err
		}
		password, err := n.String("password", "")
		if err != nil {
			return nil, err
		}
		if env, _ := n.String("password_env", ""); password == "" && env != "" {
			password = os.Getenv(env)
		}
		cluster, err := n.String("cluster", "")
		if err != nil {
			return nil, err
		}
		prefix, err := n.String("engine_prefix", "")
		if err != nil {
			return nil, err
		}
		compression, err := n.String("compression", "")
		if err != nil {
			return nil, err
		}
		return OpenWith(Options{Addrs: strings.Split(addr, ","), User: user, Password: password, Cluster: cluster, EnginePrefix: prefix, Compression: compression})
	})
}
