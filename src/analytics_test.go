package clickhouse

import (
	"os"
	"strings"
	"testing"

	"github.com/tycheg/reasonr-engine/port"
	"github.com/tycheg/reasonr-engine/port/porttest"
)

// TestAnalytics: the analytics stores' conformance suite on a ClickHouse
// server (REASONR_TEST_CLICKHOUSE: addr,user,password) or a cluster
// (addr|addr|…,user,password,cluster).
func TestAnalytics(t *testing.T) {
	cfg := os.Getenv("REASONR_TEST_CLICKHOUSE")
	if cfg == "" {
		t.Skip("REASONR_TEST_CLICKHOUSE is not set (host:9000,user,password[,cluster])")
	}
	p := strings.Split(cfg, ",")
	for len(p) < 4 {
		p = append(p, "")
	}
	porttest.RunAnalytics(t, func(t *testing.T) port.AnalyticsStore {
		s, err := OpenWith(Options{Addrs: strings.Split(p[0], "|"), User: p[1], Password: p[2], Cluster: p[3]})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}
