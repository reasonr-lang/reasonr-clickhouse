package clickhouse

import (
	"os"
	"strings"
	"testing"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/porttest"
)

// TestAnalytics: the analytics stores' conformance suite on a ClickHouse
// server (REASONR_TEST_CLICKHOUSE: addr,user,password) or a cluster
// (addr|addr|…,user,password,cluster).
func TestAnalytics(t *testing.T) { testAnalytics(t, "") }

// TestAnalyticsZstd: the suite with the codecs by kind (compression:
// zstd(1), compiler plan 0052, P6): the server takes every column's codec.
func TestAnalyticsZstd(t *testing.T) { testAnalytics(t, "zstd(1)") }

// TestCompression: the compression setting's forms.
func TestCompression(t *testing.T) {
	for in, want := range map[string]int{"": 0, "lz4": 0, "zstd(1)": 1, "zstd(9)": 9} {
		if got, err := zstdLevel(in); err != nil || got != want {
			t.Errorf("%q: %d %v", in, got, err)
		}
	}
	for _, bad := range []string{"zstd", "zstd(0)", "zstd(10)", "gzip", "zstd(1)x"} {
		if _, err := zstdLevel(bad); err == nil {
			t.Errorf("%q taken", bad)
		}
	}
}

func testAnalytics(t *testing.T, compression string) {
	cfg := os.Getenv("REASONR_TEST_CLICKHOUSE")
	if cfg == "" {
		t.Skip("REASONR_TEST_CLICKHOUSE is not set (host:9000,user,password[,cluster])")
	}
	p := strings.Split(cfg, ",")
	for len(p) < 4 {
		p = append(p, "")
	}
	porttest.RunAnalytics(t, func(t *testing.T) port.AnalyticsStore {
		s, err := OpenWith(Options{Addrs: strings.Split(p[0], "|"), User: p[1], Password: p[2], Cluster: p[3], Compression: compression})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

// TestBlocks: a rebuild's rows by blocks of at most n, the types kept.
func TestBlocks(t *testing.T) {
	a, b := &port.AnalyticsTable{Type: "A"}, &port.AnalyticsTable{Type: "B"}
	rows := func(n int) []port.AnalyticsRow { return make([]port.AnalyticsRow, n) }
	got := blocks([]port.AnalyticsRows{{Table: a, Rows: rows(5)}, {Table: b, Rows: rows(4)}}, 3)
	var sizes []int
	for _, blk := range got {
		n := 0
		for _, g := range blk {
			n += len(g.Rows)
		}
		sizes = append(sizes, n)
	}
	if len(got) != 3 || sizes[0] != 3 || sizes[1] != 3 || sizes[2] != 3 || got[1][0].Table != a || got[1][1].Table != b {
		t.Errorf("blocks: %v", sizes)
	}
}
