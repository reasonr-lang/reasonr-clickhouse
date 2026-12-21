package clickhouse

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/porttest"
	"github.com/reasonr-lang/reasonr-engine/port/registry"
)

// TestRegistration: the store from engine.yaml — the address in addr or
// in an environment variable, the password in the configuration or the
// environment, a cluster's engine prefix only with its cluster, the
// compression's names — pings the server; a tenant's database drops, a
// BI user of its own reads it alone (compiler plan 0061, C2).
func TestRegistration(t *testing.T) {
	f := registry.Registered().Stores["clickhouse"]
	if f == nil {
		t.Fatal("the store is not registered")
	}
	open := func(yaml string) (any, error) {
		n, err := port.ParseNode([]byte(yaml))
		if err != nil {
			t.Fatal(err)
		}
		return f(n, registry.Deps{})
	}
	for yaml, want := range map[string]string{
		"{type: clickhouse}": "set addr",
		"{type: clickhouse, addr_env: REASONR_TEST_NO_SUCH_ADDR}":     "set addr",
		"{type: clickhouse, addr: x:9000, colour: red}":               "colour",
		"{type: clickhouse, addr: x:9000, engine_prefix: Repl}":       "set cluster",
		"{type: clickhouse, addr: x:9000, compression: brotli}":       "compression",
		"{type: clickhouse, addr: x:9000, compression: \"zstd(12)\"}": "compression",
	} {
		if _, err := open(yaml); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", yaml, err, want)
		}
	}
	cfg := os.Getenv("REASONR_TEST_CLICKHOUSE")
	if cfg == "" {
		t.Skip("REASONR_TEST_CLICKHOUSE is not set (host:9000,user,password[,cluster])")
	}
	p := strings.Split(cfg, ",")
	for len(p) < 4 {
		p = append(p, "")
	}
	t.Setenv("REASONR_TEST_CH_ADDR", p[0])
	t.Setenv("REASONR_TEST_CH_PASSWORD", p[2])
	v, err := open("{type: clickhouse, addr_env: REASONR_TEST_CH_ADDR, user: " + p[1] + ", password_env: REASONR_TEST_CH_PASSWORD, compression: \"zstd(3)\"}")
	if err != nil {
		t.Fatal(err)
	}
	s := v.(*Store)
	defer s.Close()
	ctx := context.Background()
	if err := s.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if !s.EnsureWhole() {
		t.Error("the tables are not ensured whole")
	}
	tenant := port.Tenant("bi" + strings.ReplaceAll(string(porttest.T1), "-", ""))
	if _, err := s.EnsureBIUser(ctx, tenant, "it's"); err == nil {
		t.Error("a password with a quote")
	}
	user, err := s.EnsureBIUser(ctx, tenant, "secret1")
	if err != nil || !strings.HasSuffix(user, "_bi") {
		t.Fatalf("the BI user %q: %v", user, err)
	}
	if err := s.DropTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if err := s.conn.Exec(ctx, "DROP USER IF EXISTS "+ident(user)); err != nil {
		t.Fatal(err)
	}
	if _, err := Open([]string{p[0]}, p[1], p[2]); err != nil {
		t.Errorf("open: %v", err)
	}
	_ = New(s.conn)
}
