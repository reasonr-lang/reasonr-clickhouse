package clickhouse

import (
	"os"
	"strings"
	"testing"

	"github.com/tycheg/reasonr-engine/port"
	"github.com/tycheg/reasonr-engine/port/porttest"
)

// TestAnalytics: the analytics stores' conformance suite on a ClickHouse
// server (REASONR_TEST_CLICKHOUSE: addr,user,password).
func TestAnalytics(t *testing.T) {
	cfg := os.Getenv("REASONR_TEST_CLICKHOUSE")
	if cfg == "" {
		t.Skip("REASONR_TEST_CLICKHOUSE is not set (host:9000,user,password)")
	}
	p := strings.Split(cfg, ",")
	for len(p) < 3 {
		p = append(p, "")
	}
	porttest.RunAnalytics(t, func(t *testing.T) port.AnalyticsStore {
		s, err := Open([]string{p[0]}, p[1], p[2])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}
