// Package clickhouse is ReasonR's analytics store on ClickHouse (compiler
// plan 0047): a database per tenant, so a tenant's BI user reaches only its
// own, and in it one wide table of every event of every type (D1) — the
// row's own columns, then a column per field of each type's events,
// <Type>.<field>, empty for the other events. It keeps no entity rows: it
// is the store of analytics: in engine.yaml.
//
//	stores:
//	  main:      { type: postgres, dsn: "postgres://app@db/main" }
//	  analytics: { type: clickhouse, addr: "ch:9000", user: reasonr, password_env: CH_PASSWORD }
//	analytics: analytics
package clickhouse

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/tycheg/reasonr-engine/port"
	"github.com/tycheg/reasonr-engine/port/registry"
)

// Store is the analytics on a ClickHouse server.
type Store struct {
	conn driver.Conn
}

var _ port.AnalyticsStore = (*Store)(nil)

// New returns a store over a connection.
func New(conn driver.Conn) *Store { return &Store{conn: conn} }

// Open connects to a server: its native protocol's addresses, the user and
// its password.
func Open(addrs []string, user, password string) (*Store, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: addrs,
		Auth: clickhouse.Auth{Username: user, Password: password},
		Settings: clickhouse.Settings{
			// The databases spill a large group or sort to disk instead of
			// failing (§4 of plan 0047).
			"max_bytes_before_external_group_by": 1 << 30,
			"max_bytes_before_external_sort":     1 << 30,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("clickhouse: %w", err)
	}
	if err := conn.Ping(context.Background()); err != nil {
		return nil, fmt.Errorf("clickhouse: %w", err)
	}
	return New(conn), nil
}

// Close closes the connections.
func (s *Store) Close() error { return s.conn.Close() }

func init() {
	registry.RegisterStore("clickhouse", func(n *port.Node, _ registry.Deps) (any, error) {
		if err := n.Only("type", "addr", "user", "password", "password_env"); err != nil {
			return nil, err
		}
		addr, err := n.String("addr", "")
		if err != nil {
			return nil, err
		}
		if addr == "" {
			return nil, fmt.Errorf("clickhouse: set addr, host:9000 (several: a,b)")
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
		return Open(strings.Split(addr, ","), user, password)
	})
}
