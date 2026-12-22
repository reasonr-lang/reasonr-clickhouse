package clickhouse

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// database is a tenant's database: an_ and the tenant's name, its letters
// and digits kept and the rest as _xx.
func database(t port.Tenant) string {
	var b strings.Builder
	b.WriteString("an_")
	for _, r := range string(t) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r + 'a' - 'A')
		default:
			fmt.Fprintf(&b, "_%x", r)
		}
	}
	return b.String()
}

// ident quotes a name.
func ident(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

func rowsTable(t port.Tenant) string { return ident(database(t)) + ".rows" }

// scopeTable keeps a type's entities' current scope fields.
func scopeTable(t port.Tenant, typ string) string {
	return ident(database(t)) + "." + ident("scope_"+typ)
}

// insertScopes writes the entities' scope fields; ReplacingMergeTree keeps
// each id's latest version (read with FINAL).
func (s *Store) insertScopes(ctx context.Context, sr port.ScopeRows) error {
	if len(sr.Rows) == 0 {
		return nil
	}
	q := "INSERT INTO " + scopeTable(sr.Tenant, sr.Table.Type) + " (id, version"
	for _, c := range sr.Table.Scope {
		q += ", " + ident("@"+c.Name)
	}
	batch, err := s.conn.PrepareBatch(ctx, q+")")
	if err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	for _, r := range sr.Rows {
		id, err := idText(r.ID)
		if err != nil {
			return err
		}
		vals := []any{id, uint64(r.Version)}
		for i, c := range sr.Table.Scope {
			var x port.Scalar
			if i < len(r.Values) {
				x = r.Values[i]
			}
			vals = append(vals, chValue(c, true, x))
		}
		if err := batch.Append(vals...); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	return batch.Send()
}

// columnName is a type's field's column in the wide table.
// columnName is a field's column in the wide table: Booking/Ride/price/amount.
// No dot: ClickHouse takes dotted array columns for a Nested structure's,
// whose arrays must be of one length in a row.
func columnName(typ, field string) string {
	return strings.ReplaceAll(typ+"/"+field, ".", "/")
}

func kindType(k port.AnalyticsKind) string {
	switch k {
	case port.AInt, port.ADuration, port.ATime:
		return "Int64"
	case port.AFloat:
		return "Float64"
	case port.ADecimal:
		return "Decimal(38, 18)"
	case port.ABool:
		return "Bool"
	case port.AUUID:
		return "UUID"
	case port.ADate:
		return "Date32"
	case port.ATimestamp:
		return "DateTime64(6, 'UTC')"
	case port.AEnum:
		return "LowCardinality(String)"
	}
	return "String"
}

func columnType(c port.AnalyticsColumn) string {
	if c.List {
		return "Array(" + kindType(c.Kind) + ")"
	}
	if c.Kind == port.AEnum {
		return "LowCardinality(Nullable(String))"
	}
	return "Nullable(" + kindType(c.Kind) + ")"
}

// codec is a column's codec by its kind at the store's ZSTD level (compiler
// plan 0052, P6): integers, durations, times of day and dates T64 then ZSTD,
// floats Gorilla then ZSTD, the others ZSTD; enums stay LowCardinality, and
// at level 0 every column has the server's default (LZ4).
func (s *Store) codec(c port.AnalyticsColumn) string {
	if s.zstd == 0 || c.Kind == port.AEnum {
		return ""
	}
	z := fmt.Sprintf("ZSTD(%d)", s.zstd)
	if c.List {
		return " CODEC(" + z + ")"
	}
	switch c.Kind {
	case port.AInt, port.ADuration, port.ATime, port.ADate:
		return " CODEC(T64, " + z + ")"
	case port.AFloat:
		return " CODEC(Gorilla, " + z + ")"
	}
	return " CODEC(" + z + ")"
}

// rowCodecs are the codecs of the wide table's own columns: the time and
// the position grow within a part's order — Delta then ZSTD.
func (s *Store) rowCodecs() (at, position, id string) {
	if s.zstd == 0 {
		return "", "", ""
	}
	z := fmt.Sprintf("ZSTD(%d)", s.zstd)
	return " CODEC(Delta, " + z + ")", " CODEC(Delta, " + z + ")", " CODEC(" + z + ")"
}

// EnsureWhole: the engine gives a tenant's every table at once — they are
// columns of one wide table, added by one ALTER, not one per type.
func (s *Store) EnsureWhole() bool { return true }

// EnsureAnalytics creates the tenants' databases, the wide table and the
// columns a model's release adds (ADD COLUMN: no row is rewritten).
func (s *Store) EnsureAnalytics(ctx context.Context, l *port.AnalyticsLayout, tenants []port.Tenant) error {
	for _, tenant := range tenants {
		db := ident(database(tenant))
		at, pos, id := s.rowCodecs()
		stmts := []string{
			s.createDatabase(db),
			"CREATE TABLE IF NOT EXISTS " + rowsTable(tenant) + ` (
				type LowCardinality(String), event LowCardinality(String), at DateTime64(6, 'UTC')` + at + `,
				position UInt64` + pos + `, seq UInt32` + pos + `, id String` + id + `,
				by LowCardinality(Nullable(String))
			) ENGINE = ` + s.engine("MergeTree") + ` PARTITION BY toYYYYMM(at) ORDER BY (type, event, at, position, seq)
			SETTINGS min_bytes_for_wide_part = 268435456`,
			"CREATE TABLE IF NOT EXISTS " + db + ".applied (k UInt8, pos UInt64) ENGINE = " + s.engine("ReplacingMergeTree(pos)") + " ORDER BY k",
			// Who made the unit of work (committedBy): a table made before 0.8.1 gets it.
			"ALTER TABLE " + rowsTable(tenant) + " ADD COLUMN IF NOT EXISTS by LowCardinality(Nullable(String))",
		}
		// The types' columns in one statement: each ALTER is a change of
		// the table's metadata, and a new tenant's first rows add many.
		var adds []string
		for _, t := range l.Tables {
			for _, c := range t.Columns {
				adds = append(adds, "ADD COLUMN IF NOT EXISTS "+ident(columnName(t.Type, c.Name))+" "+columnType(c)+s.codec(c))
			}
		}
		if len(adds) > 0 {
			stmts = append(stmts, "ALTER TABLE "+rowsTable(tenant)+" "+strings.Join(adds, ", "))
		}
		for _, t := range l.Tables {
			if len(t.Scope) > 0 {
				// The entities' current scope fields, the latest version kept.
				stmts = append(stmts, "CREATE TABLE IF NOT EXISTS "+scopeTable(tenant, t.Type)+
					" (id String, version UInt64) ENGINE = "+s.engine("ReplacingMergeTree(version)")+" ORDER BY id")
				scope := make([]string, len(t.Scope))
				for i, c := range t.Scope {
					scope[i] = "ADD COLUMN IF NOT EXISTS " + ident("@"+c.Name) + " " + columnType(c) + s.codec(c)
				}
				stmts = append(stmts, "ALTER TABLE "+scopeTable(tenant, t.Type)+" "+strings.Join(scope, ", "))
			}
		}
		for _, r := range l.Rollups {
			stmts = append(stmts, s.rollupDDL(tenant, &r)...)
		}
		for _, q := range stmts {
			if err := s.conn.Exec(ctx, q); err != nil {
				return fmt.Errorf("clickhouse: %s: %w", q, err)
			}
		}
	}
	return nil
}

// rollupTable keeps a rollup's groups (AggregatingMergeTree: the parts
// merge by its keys, adding the sums, keeping the least and the greatest);
// rollupDistinct a distinct count's values per group.
func rollupTable(t port.Tenant, name string) string {
	return ident(database(t)) + "." + ident("R:"+name)
}

func rollupDistinct(t port.Tenant, name, measure string) string {
	return ident(database(t)) + "." + ident("R:"+name+":"+measure)
}

func rollupKeys(r *port.RollupTable) []string {
	var out []string
	for _, k := range r.Keys {
		out = append(out, ident(k.Name))
	}
	return out
}

func (s *Store) rollupDDL(tenant port.Tenant, r *port.RollupTable) []string {
	var cols []string
	for _, k := range r.Keys {
		cols = append(cols, ident(k.Name)+" "+nullable(k.Kind))
	}
	keys := strings.Join(rollupKeys(r), ", ")
	main := cols
	var stmts []string
	for _, m := range r.Measures {
		switch m.Func {
		case port.AggCountDistinct:
			stmts = append(stmts, "CREATE TABLE IF NOT EXISTS "+rollupDistinct(tenant, r.Name, m.Name)+" ("+strings.Join(cols, ", ")+", v "+nullable(m.Kind)+
				") ENGINE = "+s.engine("ReplacingMergeTree")+" ORDER BY ("+keys+", v) SETTINGS allow_nullable_key = 1")
		case port.AggCount:
			main = append(main, ident(m.Name)+" SimpleAggregateFunction(sum, Int64)")
		case port.AggSum:
			main = append(main, ident(m.Name)+" SimpleAggregateFunction(sum, "+kindType(m.Kind)+")")
		case port.AggMin:
			main = append(main, ident(m.Name)+" SimpleAggregateFunction(min, "+nullable(m.Kind)+")")
		case port.AggMax:
			main = append(main, ident(m.Name)+" SimpleAggregateFunction(max, "+nullable(m.Kind)+")")
		}
	}
	return append([]string{"CREATE TABLE IF NOT EXISTS " + rollupTable(tenant, r.Name) + " (" + strings.Join(main, ", ") +
		") ENGINE = " + s.engine("AggregatingMergeTree") + " ORDER BY (" + keys + ") SETTINGS allow_nullable_key = 1"}, stmts...)
}

// nullable is a kind's nullable type (LowCardinality outside for an enum).
func nullable(k port.AnalyticsKind) string {
	if k == port.AEnum {
		return "LowCardinality(Nullable(String))"
	}
	return "Nullable(" + kindType(k) + ")"
}

// insertRollup adds a batch's deltas to a rollup: the groups as rows, the
// table merging them; a distinct count's values as rows of its table. A
// repeated batch is the same block: its token deduplicates it.
func (s *Store) insertRollup(ctx context.Context, d port.RollupDeltas, token string) error {
	r := d.Rollup
	nk := len(r.Keys)
	cols := rollupKeys(r)
	var measures []int
	for i, m := range r.Measures {
		if m.Func != port.AggCountDistinct {
			cols = append(cols, ident(m.Name))
			measures = append(measures, i)
		}
	}
	keyCol := func(i int, x port.Scalar) any { return chValue(port.AnalyticsColumn{Kind: r.Keys[i].Kind}, true, x) }
	if len(d.Groups) > 0 {
		bctx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"insert_deduplication_token": token + ":" + r.Name}))
		batch, err := s.conn.PrepareBatch(bctx, "INSERT INTO "+rollupTable(d.Tenant, r.Name)+" ("+strings.Join(cols, ", ")+")")
		if err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
		for _, g := range d.Groups {
			var vals []any
			for i := range r.Keys {
				vals = append(vals, keyCol(i, g[i]))
			}
			for _, i := range measures {
				m := r.Measures[i]
				x := g[nk+i]
				switch {
				case m.Func == port.AggCount || m.Func == port.AggSum && x == nil:
					if x == nil {
						x = int64(0)
						if m.Kind == port.ADecimal {
							x = "0"
						}
					}
					vals = append(vals, plain(m.Kind, m.Func, x))
				case m.Func == port.AggSum:
					vals = append(vals, plain(m.Kind, m.Func, x))
				default:
					vals = append(vals, chValue(port.AnalyticsColumn{Kind: m.Kind}, true, x))
				}
			}
			if err := batch.Append(vals...); err != nil {
				return fmt.Errorf("clickhouse: %w", err)
			}
		}
		if err := batch.Send(); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	for i, m := range r.Measures {
		if m.Func != port.AggCountDistinct {
			continue
		}
		bctx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"insert_deduplication_token": token + ":" + r.Name + ":" + m.Name}))
		batch, err := s.conn.PrepareBatch(bctx, "INSERT INTO "+rollupDistinct(d.Tenant, r.Name, m.Name)+" ("+strings.Join(rollupKeys(r), ", ")+", v)")
		if err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
		n := 0
		for _, g := range d.Groups {
			values, _ := g[nk+i].([]port.Scalar)
			for _, v := range values {
				var vals []any
				for k := range r.Keys {
					vals = append(vals, keyCol(k, g[k]))
				}
				vals = append(vals, chValue(port.AnalyticsColumn{Kind: m.Kind}, true, v))
				if err := batch.Append(vals...); err != nil {
					return fmt.Errorf("clickhouse: %w", err)
				}
				n++
			}
		}
		if n == 0 {
			_ = batch.Abort()
			continue
		}
		if err := batch.Send(); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	return nil
}

// plain is a sum's or a count's value, not nullable.
func plain(k port.AnalyticsKind, f port.AggFunc, x port.Scalar) any {
	if f == port.AggCount {
		n, _ := x.(int64)
		return n
	}
	switch v := x.(type) {
	case int64:
		if k == port.ADecimal {
			return decimal.NewFromInt(v)
		}
		return v
	case float64:
		return v
	case string:
		d, _ := decimal.NewFromString(v)
		return d
	}
	return x
}

// AppendAnalytics inserts a batch: a block per tenant, deduplicated by a
// token of its rows' positions (ClickHouse has no transactions — the same
// block repeated is the same token), then the tenant's position.
func (s *Store) AppendAnalytics(ctx context.Context, b *port.AnalyticsBatch) error {
	// A tenant's work: its rows, scope rows and rollup deltas, then its
	// applied position — in that order, so a repeat finds what is done.
	type work struct {
		rows    []port.AnalyticsRows
		scopes  []port.ScopeRows
		rollups []port.RollupDeltas
	}
	by := map[port.Tenant]*work{}
	of := func(t port.Tenant) *work {
		w := by[t]
		if w == nil {
			w = &work{}
			by[t] = w
		}
		return w
	}
	for _, r := range b.Rows {
		of(r.Tenant).rows = append(of(r.Tenant).rows, r)
	}
	for _, sr := range b.Scopes {
		of(sr.Tenant).scopes = append(of(sr.Tenant).scopes, sr)
	}
	for _, d := range b.Rollups {
		of(d.Tenant).rollups = append(of(d.Tenant).rollups, d)
	}
	for t := range b.Applied {
		of(t)
	}
	token := ""
	if len(b.Rollups) > 0 {
		token = batchToken(b)
	}
	// The tenants' databases are apart: their work goes at once, a few at
	// a time — a batch of many tenants is not their round trips in a row.
	sem := make(chan struct{}, appendParallel)
	errs := make(chan error, len(by))
	for tenant, w := range by {
		sem <- struct{}{}
		go func() {
			defer func() { <-sem }()
			errs <- s.appendTenant(ctx, tenant, w.rows, w.scopes, w.rollups, token, b.Applied[tenant])
		}()
	}
	var first error
	for range by {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}

// appendParallel is how many tenants' work of a batch goes at once.
const appendParallel = 8

func (s *Store) appendTenant(ctx context.Context, tenant port.Tenant, rows []port.AnalyticsRows, scopes []port.ScopeRows,
	rollups []port.RollupDeltas, token string, pos port.Position) error {
	if len(rows) > 0 {
		applied, err := s.AnalyticsApplied(ctx, tenant)
		if err != nil {
			return err
		}
		if err := s.insert(ctx, tenant, rows, applied); err != nil {
			return err
		}
	}
	for _, sr := range scopes {
		if err := s.insertScopes(ctx, sr); err != nil {
			return err
		}
	}
	for _, d := range rollups {
		if err := s.insertRollup(ctx, d, token); err != nil {
			return err
		}
	}
	if pos > 0 {
		if err := s.conn.Exec(ctx, "INSERT INTO "+ident(database(tenant))+".applied (k, pos) VALUES (0, ?)", uint64(pos)); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	return nil
}

// insert writes the rows of a tenant past its applied position (archived
// rows, position 0, always) as one block.
func (s *Store) insert(ctx context.Context, tenant port.Tenant, groups []port.AnalyticsRows, applied port.Position) error {
	cols := map[string]bool{}
	var names []string
	for _, g := range groups {
		for _, c := range g.Table.Columns {
			n := columnName(g.Table.Type, c.Name)
			if !cols[n] {
				cols[n] = true
				names = append(names, n)
			}
		}
	}
	q := "INSERT INTO " + rowsTable(tenant) + " (type, event, at, position, seq, id, by"
	for _, n := range names {
		q += ", " + ident(n)
	}
	q += ")"
	h := sha256.New()
	n := 0
	for _, g := range groups {
		for _, r := range g.Rows {
			if r.Position != 0 && r.Position <= applied {
				continue
			}
			var buf [16]byte
			binary.BigEndian.PutUint64(buf[:8], uint64(r.Position))
			binary.BigEndian.PutUint64(buf[8:], uint64(r.Seq))
			h.Write(buf[:])
			h.Write([]byte(g.Table.Type))
			n++
		}
	}
	if n == 0 {
		return nil
	}
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"insert_deduplication_token": hex.EncodeToString(h.Sum(nil))}))
	batch, err := s.conn.PrepareBatch(ctx, q)
	if err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	// A column of another type's events is empty in a row: none, or an
	// empty array (an Array is never NULL).
	colOf := map[string]port.AnalyticsColumn{}
	for _, g := range groups {
		for _, c := range g.Table.Columns {
			colOf[columnName(g.Table.Type, c.Name)] = c
		}
	}
	for _, g := range groups {
		index := map[string]int{}
		for i, c := range g.Table.Columns {
			index[columnName(g.Table.Type, c.Name)] = i
		}
		for _, r := range g.Rows {
			if r.Position != 0 && r.Position <= applied {
				continue
			}
			id, err := idText(r.ID)
			if err != nil {
				return err
			}
			var by *string
			if r.By != "" {
				by = &r.By
			}
			vals := []any{g.Table.Type, r.Event, r.At.UTC(), uint64(r.Position), uint32(r.Seq), id, by}
			for _, name := range names {
				i, ok := index[name]
				var x port.Scalar
				var c port.AnalyticsColumn
				if ok {
					c = g.Table.Columns[i]
					if i < len(r.Values) {
						x = r.Values[i]
					}
				} else {
					c = colOf[name]
				}
				vals = append(vals, chValue(c, ok, x))
			}
			if err := batch.Append(vals...); err != nil {
				return fmt.Errorf("clickhouse: %w", err)
			}
		}
	}
	return batch.Send()
}

// idText is an identifier's text: a uuid's canonical form, a number's digits.
func idText(x port.Scalar) (string, error) {
	switch v := x.(type) {
	case [16]byte:
		return uuid.UUID(v).String(), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case string:
		return v, nil
	}
	return "", fmt.Errorf("clickhouse: an identifier %T", x)
}

// chValue is a column's value as the driver appends it: a pointer for a
// nullable column (nil — none), a slice for a list.
func chValue(c port.AnalyticsColumn, ok bool, x port.Scalar) any {
	if c.List {
		items, _ := x.([]port.Scalar)
		switch c.Kind {
		case port.AInt, port.ADuration, port.ATime:
			out := []int64{}
			for _, v := range items {
				n, _ := v.(int64)
				out = append(out, n)
			}
			return out
		case port.AFloat:
			out := []float64{}
			for _, v := range items {
				n, _ := v.(float64)
				out = append(out, n)
			}
			return out
		case port.ADecimal:
			out := []decimal.Decimal{}
			for _, v := range items {
				s, _ := v.(string)
				d, _ := decimal.NewFromString(s)
				out = append(out, d)
			}
			return out
		case port.AUUID:
			out := []uuid.UUID{}
			for _, v := range items {
				u, _ := v.([16]byte)
				out = append(out, uuid.UUID(u))
			}
			return out
		case port.ADate, port.ATimestamp:
			out := []time.Time{}
			for _, v := range items {
				t, _ := v.(time.Time)
				out = append(out, t.UTC())
			}
			return out
		case port.ABool:
			out := []bool{}
			for _, v := range items {
				b, _ := v.(bool)
				out = append(out, b)
			}
			return out
		}
		out := []string{}
		for _, v := range items {
			s, _ := v.(string)
			out = append(out, s)
		}
		return out
	}
	if !ok || x == nil {
		return nil
	}
	switch v := x.(type) {
	case int64:
		return &v
	case float64:
		return &v
	case bool:
		return &v
	case time.Time:
		t := v.UTC()
		return &t
	case [16]byte:
		u := uuid.UUID(v)
		return &u
	case string:
		if c.Kind == port.ADecimal {
			d, err := decimal.NewFromString(v)
			if err != nil {
				return nil
			}
			return &d
		}
		return &v
	}
	return nil
}

// AnalyticsApplied is the position a tenant's rows were written up to.
func (s *Store) AnalyticsApplied(ctx context.Context, tenant port.Tenant) (port.Position, error) {
	var pos uint64
	err := s.conn.QueryRow(ctx, "SELECT max(pos) FROM "+ident(database(tenant))+".applied").Scan(&pos)
	if err != nil {
		if strings.Contains(err.Error(), "UNKNOWN_DATABASE") || strings.Contains(err.Error(), "UNKNOWN_TABLE") {
			return 0, nil
		}
		return 0, fmt.Errorf("clickhouse: %w", err)
	}
	return port.Position(pos), nil
}

// ReplaceAnalytics drops a tenant's rows of the layout's types and writes
// them anew.
func (s *Store) ReplaceAnalytics(ctx context.Context, tenant port.Tenant, l *port.AnalyticsLayout, rows []port.AnalyticsRows, scopes []port.ScopeRows, rollups []port.RollupDeltas, upto port.Position) error {
	if err := s.EnsureAnalytics(ctx, l, []port.Tenant{tenant}); err != nil {
		return err
	}
	var types []string
	for _, t := range l.Tables {
		types = append(types, lit(t.Type))
	}
	if len(types) > 0 {
		if err := s.conn.Exec(ctx, "DELETE FROM "+rowsTable(tenant)+" WHERE type IN ("+strings.Join(types, ", ")+")"); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
	}
	if err := s.conn.Exec(ctx, "TRUNCATE TABLE "+ident(database(tenant))+".applied"); err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	for _, part := range blocks(rows, rebuildBlock) {
		if err := s.insert(ctx, tenant, part, 0); err != nil {
			return err
		}
	}
	for _, t := range l.Tables {
		if len(t.Scope) > 0 {
			if err := s.conn.Exec(ctx, "TRUNCATE TABLE "+scopeTable(tenant, t.Type)); err != nil {
				return fmt.Errorf("clickhouse: %w", err)
			}
		}
	}
	for _, sr := range scopes {
		if err := s.insertScopes(ctx, sr); err != nil {
			return err
		}
	}
	for _, r := range l.Rollups {
		if err := s.conn.Exec(ctx, "TRUNCATE TABLE "+rollupTable(tenant, r.Name)); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
		for _, m := range r.Measures {
			if m.Func == port.AggCountDistinct {
				if err := s.conn.Exec(ctx, "TRUNCATE TABLE "+rollupDistinct(tenant, r.Name, m.Name)); err != nil {
					return fmt.Errorf("clickhouse: %w", err)
				}
			}
		}
	}
	for _, d := range rollups {
		if err := s.insertRollup(ctx, d, "rebuild:"+strconv.FormatUint(uint64(upto), 10)+":"+strconv.FormatInt(time.Now().UnixNano(), 10)); err != nil {
			return err
		}
	}
	return s.conn.Exec(ctx, "INSERT INTO "+ident(database(tenant))+".applied (k, pos) VALUES (0, ?)", uint64(upto))
}

// rebuildBlock is the rows of a rebuild's block. A wide table's block takes
// a server's memory by its columns, and a part of over 256 MB a file per
// column: a tenant's whole history in one block would take both.
const rebuildBlock = 50000

// blocks splits the rows of several types into blocks of at most n rows.
func blocks(groups []port.AnalyticsRows, n int) [][]port.AnalyticsRows {
	var out [][]port.AnalyticsRows
	var cur []port.AnalyticsRows
	size := 0
	for _, g := range groups {
		for len(g.Rows) > 0 {
			take := min(len(g.Rows), n-size)
			cur = append(cur, port.AnalyticsRows{Tenant: g.Tenant, Table: g.Table, Rows: g.Rows[:take]})
			g.Rows = g.Rows[take:]
			if size += take; size == n {
				out, cur, size = append(out, cur), nil, 0
			}
		}
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

// lit is a string literal.
func lit(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

// Aggregate runs an aggregate search computed by ClickHouse.
func (s *Store) Aggregate(ctx context.Context, tenant port.Tenant, q *port.AggQuery) (*port.AggResult, error) {
	b := &aggSQL{q: q}
	sql, err := b.build(tenant)
	if err != nil {
		return nil, err
	}
	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		if strings.Contains(err.Error(), "UNKNOWN_DATABASE") {
			return nil, fmt.Errorf("clickhouse: tenant %s has no analytics yet: %w", tenant, err)
		}
		return nil, fmt.Errorf("clickhouse: %w", err)
	}
	defer rows.Close()
	kinds := append([]port.AnalyticsKind(nil), q.KeyKinds...)
	for _, f := range q.Aggs {
		kinds = append(kinds, aggKind(f))
	}
	types := rows.ColumnTypes()
	res := &port.AggResult{}
	for rows.Next() {
		dst := make([]any, len(types))
		for i, t := range types {
			dst[i] = reflect.New(t.ScanType()).Interface()
		}
		if err := rows.Scan(dst...); err != nil {
			return nil, fmt.Errorf("clickhouse: %w", err)
		}
		g := make([]port.Scalar, len(kinds))
		for i := range kinds {
			if g[i], err = scalarOf(kinds[i], reflect.ValueOf(dst[i]).Elem().Interface()); err != nil {
				return nil, fmt.Errorf("clickhouse: value %d: %w", i, err)
			}
		}
		res.Groups = append(res.Groups, g)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if q.Page && len(res.Groups) > q.Size {
		res.Groups = res.Groups[:q.Size]
		res.Next = "o:" + strconv.Itoa(b.offset+q.Size)
	}
	return res, nil
}

func aggKind(f port.AggFn) port.AnalyticsKind {
	switch f.Func {
	case port.AggCount, port.AggCountDistinct:
		return port.AInt
	case port.AggAvg:
		if f.Kind == port.ADecimal || f.Kind == port.ADuration {
			return f.Kind
		}
		return port.AFloat
	}
	return f.Kind
}

// scalarOf is a value the driver read as a scalar of its kind.
func scalarOf(k port.AnalyticsKind, v any) (port.Scalar, error) {
	rv := reflect.ValueOf(v)
	for rv.IsValid() && rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, nil
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return nil, nil
	}
	v = rv.Interface()
	switch k {
	case port.AInt, port.ADuration, port.ATime:
		switch n := v.(type) {
		case int64:
			return n, nil
		case uint64:
			return int64(n), nil
		case int32:
			return int64(n), nil
		case uint32:
			return int64(n), nil
		case uint8:
			return int64(n), nil
		case float64:
			return int64(n), nil
		case decimal.Decimal:
			return n.IntPart(), nil
		}
	case port.AFloat:
		switch n := v.(type) {
		case float64:
			return n, nil
		case decimal.Decimal:
			f, _ := n.Float64()
			return f, nil
		case int64:
			return float64(n), nil
		case uint64:
			return float64(n), nil
		}
	case port.ADecimal:
		switch n := v.(type) {
		case decimal.Decimal:
			return n.StringFixed(18), nil
		case int64:
			return strconv.FormatInt(n, 10), nil
		case float64:
			return strconv.FormatFloat(n, 'f', -1, 64), nil
		}
	case port.AString, port.AEnum:
		if s, ok := v.(string); ok {
			return s, nil
		}
	case port.ABool:
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case port.AUUID:
		switch u := v.(type) {
		case uuid.UUID:
			return [16]byte(u), nil
		case string:
			p, err := uuid.Parse(u)
			return [16]byte(p), err
		}
	case port.ADate, port.ATimestamp:
		if t, ok := v.(time.Time); ok {
			return t.UTC(), nil
		}
	}
	return nil, fmt.Errorf("a %T for kind %d", v, k)
}

// aggSQL builds an aggregate search's statement, its values inlined as
// literals (a zone of a bucket must be a constant).
type aggSQL struct {
	q      *port.AggQuery
	offset int
	n      int
}

func (b *aggSQL) build(tenant port.Tenant) (string, error) {
	if b.q.Rollup != nil {
		return b.rollup(tenant)
	}
	q := b.q
	var sel, group []string
	for i, k := range q.Keys {
		x, err := b.expr(k)
		if err != nil {
			return "", err
		}
		sel = append(sel, x+" AS k"+strconv.Itoa(i))
		group = append(group, "k"+strconv.Itoa(i))
	}
	for i, f := range q.Aggs {
		x, err := b.agg(f)
		if err != nil {
			return "", err
		}
		sel = append(sel, x+" AS a"+strconv.Itoa(i))
	}
	if len(sel) == 0 {
		sel = append(sel, "1")
	}
	where := []string{"type = " + lit(q.Table.Type)}
	if q.Event != "" {
		where = append(where, "event = "+lit(q.Event))
	}
	if q.Where != nil {
		x, err := b.expr(q.Where)
		if err != nil {
			return "", err
		}
		where = append(where, "coalesce("+x+", false)")
	}
	if q.Scope != nil {
		// The caller's scopes over the entities' current fields.
		x, err := b.expr(q.Scope)
		if err != nil {
			return "", err
		}
		where = append(where, "id IN (SELECT id FROM "+scopeTable(tenant, q.Table.Type)+" FINAL WHERE coalesce("+x+", false))")
	}
	sql := "SELECT " + strings.Join(sel, ", ") + " FROM " + rowsTable(tenant) + " WHERE " + strings.Join(where, " AND ")
	if q.Totals {
		return sql, nil
	}
	if len(group) > 0 {
		sql += " GROUP BY " + strings.Join(group, ", ")
	}
	if q.Having != nil {
		x, err := b.expr(q.Having)
		if err != nil {
			return "", err
		}
		sql += " HAVING coalesce(" + x + ", false)"
	}
	var order []string
	for _, k := range q.Sort {
		c := "k" + strconv.Itoa(k.Index)
		if k.Agg {
			c = "a" + strconv.Itoa(k.Index)
		}
		if k.Desc {
			order = append(order, c+" DESC NULLS FIRST")
		} else {
			order = append(order, c+" ASC NULLS LAST")
		}
	}
	for i := range q.Keys {
		order = append(order, "k"+strconv.Itoa(i)+" ASC NULLS LAST")
	}
	if len(order) > 0 {
		sql += " ORDER BY " + strings.Join(order, ", ")
	}
	switch {
	case q.Page:
		if q.Cursor != "" {
			n, err := strconv.Atoi(strings.TrimPrefix(q.Cursor, "o:"))
			if err != nil || n < 0 {
				return "", errors.New("clickhouse: an invalid cursor")
			}
			b.offset = n
		}
		sql += " LIMIT " + strconv.Itoa(q.Size+1) + " OFFSET " + strconv.Itoa(b.offset)
	case q.Limit > 0:
		sql += " LIMIT " + strconv.Itoa(q.Limit)
	case q.Stream:
	default:
		sql += " LIMIT 101"
	}
	return sql, nil
}

func (b *aggSQL) agg(f port.AggFn) (string, error) {
	cond := "true"
	if f.If != nil {
		x, err := b.expr(f.If)
		if err != nil {
			return "", err
		}
		cond = "coalesce(" + x + ", false)"
	}
	if f.Func == port.AggCount {
		return "countIf(" + cond + ")", nil
	}
	x, err := b.expr(f.Arg)
	if err != nil {
		return "", err
	}
	present := "(" + cond + " AND " + x + " IS NOT NULL)"
	switch f.Func {
	case port.AggSum:
		return "coalesce(sumIf(" + x + ", " + cond + "), 0)", nil
	case port.AggAvg:
		switch f.Kind {
		case port.ADecimal:
			return "if(countIf(" + present + ") = 0, NULL, sumIf(" + x + ", " + cond + ") / countIf(" + present + "))", nil
		case port.ADuration:
			return "if(countIf(" + present + ") = 0, NULL, intDiv(sumIf(" + x + ", " + cond + "), countIf(" + present + ")))", nil
		}
		return "if(countIf(" + present + ") = 0, NULL, avgIf(toFloat64(" + x + "), " + present + "))", nil
	case port.AggMin:
		return "if(countIf(" + present + ") = 0, NULL, minIf(" + x + ", " + present + "))", nil
	case port.AggMax:
		return "if(countIf(" + present + ") = 0, NULL, maxIf(" + x + ", " + present + "))", nil
	case port.AggCountDistinct:
		return "uniqExactIf(" + x + ", " + present + ")", nil
	case port.AggQuantile:
		// percentile_disc: the first value whose cumulative share reaches q.
		b.n++
		arr := "_q" + strconv.Itoa(b.n)
		return "if(length(arraySort(groupArrayIf(" + x + ", " + present + ")) AS " + arr + ") = 0, NULL, arrayElement(" + arr +
			", toUInt64(greatest(1, ceil(" + strconv.FormatFloat(f.Q, 'g', -1, 64) + " * length(" + arr + "))))))", nil
	}
	return "", fmt.Errorf("clickhouse: aggregate %d", f.Func)
}

var binary_ = map[port.AggOp]string{
	port.AggAdd: "+", port.AggSub: "-", port.AggMul: "*", port.AggEq: "=", port.AggNe: "!=",
	port.AggLt: "<", port.AggLe: "<=", port.AggGt: ">", port.AggGe: ">=", port.AggAnd: "AND", port.AggOr: "OR",
}

func (b *aggSQL) expr(e *port.AggExpr) (string, error) {
	switch e.Op {
	case port.AggColumn:
		if b.q.Rollup != nil {
			if _, _, ok := b.q.Rollup.Column(e.Column); !ok {
				return "", fmt.Errorf("clickhouse: rollup %s has no column %s", b.q.Rollup.Name, e.Column)
			}
			return ident(e.Column), nil
		}
		switch e.Column {
		case "id":
			return "id", nil
		case "event":
			return "event", nil
		case "committedAt":
			return "at", nil
		case "committedBy":
			return "by", nil
		}
		if strings.HasPrefix(e.Column, "@") {
			if b.q.Table.ScopeColumn(e.Column[1:]) == nil {
				return "", fmt.Errorf("clickhouse: no scope field %s", e.Column[1:])
			}
			return ident(e.Column), nil
		}
		if b.q.Table.Column(e.Column) == nil {
			return "NULL", nil
		}
		return ident(columnName(b.q.Table.Type, e.Column)), nil
	case port.AggValue:
		if e.Values != nil {
			var items []string
			for _, v := range e.Values {
				l, err := literal(e.Kind, v)
				if err != nil {
					return "", err
				}
				items = append(items, l)
			}
			if len(items) == 0 {
				return "[]", nil
			}
			return "[" + strings.Join(items, ", ") + "]", nil
		}
		return literal(e.Kind, e.Value)
	case port.AggKey:
		return "k" + strconv.Itoa(e.Index), nil
	case port.AggAgg:
		return "a" + strconv.Itoa(e.Index), nil
	}
	args := make([]string, len(e.Args))
	for i, a := range e.Args {
		x, err := b.expr(a)
		if err != nil {
			return "", err
		}
		args[i] = x
	}
	switch e.Op {
	case port.AggNot:
		return "(NOT " + args[0] + ")", nil
	case port.AggNeg:
		return "(-" + args[0] + ")", nil
	case port.AggIsNone:
		return "(" + args[0] + " IS NULL)", nil
	case port.AggString:
		return "toString(" + args[0] + ")", nil
	case port.AggCoalesce:
		return "coalesce(" + args[0] + ", " + args[1] + ")", nil
	case port.AggIn:
		return "has(" + args[1] + ", " + args[0] + ")", nil
	case port.AggDiv:
		return "if(" + args[1] + " = 0, NULL, " + args[0] + " / " + args[1] + ")", nil
	case port.AggDateIn:
		return "toDate32(" + args[0] + ", " + args[1] + ")", nil
	case port.AggHourIn:
		return "toInt64(toHour(" + args[0] + ", " + args[1] + "))", nil
	case port.AggWeekIn:
		return "toDate32(toMonday(" + args[0] + ", " + args[1] + "))", nil
	case port.AggMonthIn:
		return "toDate32(toStartOfMonth(" + args[0] + ", " + args[1] + "))", nil
	}
	if op, ok := binary_[e.Op]; ok {
		return "(" + args[0] + " " + op + " " + args[1] + ")", nil
	}
	return "", fmt.Errorf("clickhouse: operation %d", e.Op)
}

// literal is a value as a ClickHouse literal of its kind.
func literal(k port.AnalyticsKind, v port.Scalar) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	switch x := v.(type) {
	case int64:
		return "toInt64(" + strconv.FormatInt(x, 10) + ")", nil
	case float64:
		return "toFloat64(" + strconv.FormatFloat(x, 'g', -1, 64) + ")", nil
	case bool:
		return strconv.FormatBool(x), nil
	case [16]byte:
		// Its text: it compares with the id column (a String) and with a
		// UUID column alike.
		return lit(uuid.UUID(x).String()), nil
	case time.Time:
		if k == port.ADate {
			return "toDate32(" + lit(x.UTC().Format(time.DateOnly)) + ")", nil
		}
		return "toDateTime64(" + lit(x.UTC().Format("2006-01-02 15:04:05.000000")) + ", 6, 'UTC')", nil
	case string:
		if k == port.ADecimal {
			if _, err := decimal.NewFromString(x); err != nil {
				return "", fmt.Errorf("clickhouse: a decimal %q", x)
			}
			return "toDecimal128(" + lit(x) + ", 18)", nil
		}
		return lit(x), nil
	}
	return "", fmt.Errorf("clickhouse: a value %T of kind %d", v, k)
}

// DropTenant drops a tenant's database (an ephemeral test tenant).
func (s *Store) DropTenant(ctx context.Context, tenant port.Tenant) error {
	// SYNC: the tables' data goes now, not after the server's delay for an
	// UNDROP — an ephemeral tenant's run makes many.
	if err := s.conn.Exec(ctx, "DROP DATABASE IF EXISTS "+ident(database(tenant))+s.onCluster()+" SYNC"); err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	return nil
}

// AggregateStream runs a stream's search: the groups as ClickHouse sends
// its blocks, each passed on before the next is read.
func (s *Store) AggregateStream(ctx context.Context, tenant port.Tenant, q *port.AggQuery, fn func(group []port.Scalar) error) error {
	b := &aggSQL{q: q}
	sql, err := b.build(tenant)
	if err != nil {
		return err
	}
	rows, err := s.conn.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	defer rows.Close()
	kinds := append([]port.AnalyticsKind(nil), q.KeyKinds...)
	for _, f := range q.Aggs {
		kinds = append(kinds, aggKind(f))
	}
	types := rows.ColumnTypes()
	dst := make([]any, len(types))
	for i, t := range types {
		dst[i] = reflect.New(t.ScanType()).Interface()
	}
	g := make([]port.Scalar, len(kinds))
	for rows.Next() {
		if err := rows.Scan(dst...); err != nil {
			return fmt.Errorf("clickhouse: %w", err)
		}
		for i := range kinds {
			if g[i], err = scalarOf(kinds[i], reflect.ValueOf(dst[i]).Elem().Interface()); err != nil {
				return fmt.Errorf("clickhouse: value %d: %w", i, err)
			}
		}
		if err := fn(g); err != nil {
			return err
		}
	}
	return rows.Err()
}

var _ port.AnalyticsBI = (*Store)(nil)

// EnsureBIUser gives a tenant's BI a user of its own that reads its
// database alone (compiler plan 0047, D11).
func (s *Store) EnsureBIUser(ctx context.Context, tenant port.Tenant, password string) (string, error) {
	if strings.ContainsAny(password, "'\\") || password == "" {
		return "", errors.New("clickhouse: a password of letters and digits")
	}
	db := database(tenant)
	user := db + "_bi"
	stmts := []string{
		s.createDatabase(ident(db)),
		"CREATE USER IF NOT EXISTS " + ident(user) + s.onCluster() + " IDENTIFIED WITH sha256_password BY '" + password + "'",
		"ALTER USER " + ident(user) + s.onCluster() + " IDENTIFIED WITH sha256_password BY '" + password + "'",
		"GRANT" + s.onCluster() + " SELECT ON " + ident(db) + ".* TO " + ident(user),
	}
	for _, q := range stmts {
		if err := s.conn.Exec(ctx, q); err != nil {
			return "", fmt.Errorf("clickhouse: %w", err)
		}
	}
	return user, nil
}

// batchToken identifies a batch's rollup deltas: the same batch again,
// the same token.
func batchToken(b *port.AnalyticsBatch) string {
	h := sha256.New()
	tenants := make([]string, 0, len(b.Applied))
	for t := range b.Applied {
		tenants = append(tenants, string(t))
	}
	sort.Strings(tenants)
	for _, t := range tenants {
		fmt.Fprintf(h, "%s:%d;", t, b.Applied[port.Tenant(t)])
	}
	for _, d := range b.Rollups {
		fmt.Fprintf(h, "%s:%v;", d.Rollup.Name, d.Groups)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// rollup is a read of a rollup (A7): its groups re-grouped, each distinct
// count from its values, joined by the keys; then filtered, ordered and
// paged as any search's groups.
func (b *aggSQL) rollup(tenant port.Tenant) (string, error) {
	q, r := b.q, b.q.Rollup
	var keys, on []string
	for i, k := range q.Keys {
		x, err := b.expr(k)
		if err != nil {
			return "", err
		}
		keys = append(keys, x+" AS k"+strconv.Itoa(i))
		on = append(on, "isNotDistinctFrom(m.k"+strconv.Itoa(i)+", %[1]s.k"+strconv.Itoa(i)+")")
	}
	where := ""
	if q.Where != nil {
		x, err := b.expr(q.Where)
		if err != nil {
			return "", err
		}
		where = " WHERE coalesce(" + x + ", false)"
	}
	group := ""
	var gk []string
	for i := range keys {
		gk = append(gk, "k"+strconv.Itoa(i))
	}
	if len(gk) > 0 {
		group = " GROUP BY " + strings.Join(gk, ", ")
	}
	sel := append([]string(nil), keys...)
	var outer []string
	for _, k := range gk {
		outer = append(outer, "m."+k+" AS "+k)
	}
	var joins string
	for i, f := range q.Aggs {
		name := "a" + strconv.Itoa(i)
		if f.Func == port.AggCountDistinct {
			if f.Arg == nil || f.Arg.Op != port.AggColumn {
				return "", errors.New("clickhouse: a rollup's distinct count reads its measure")
			}
			d := "d" + strconv.Itoa(i)
			sub := "SELECT " + strings.Join(append(append([]string(nil), keys...), "uniqExact(v) AS c"), ", ") + " FROM " +
				rollupDistinct(tenant, r.Name, f.Arg.Column) + where + group
			if len(on) > 0 {
				joins += " LEFT JOIN (" + sub + ") " + d + " ON " + fmt.Sprintf(strings.Join(on, " AND "), d)
			} else {
				joins += " CROSS JOIN (" + sub + ") " + d
			}
			outer = append(outer, "toInt64(coalesce("+d+".c, 0)) AS "+name)
			continue
		}
		var x string
		if f.Func == port.AggCount {
			x = "count()"
		} else {
			arg, err := b.expr(f.Arg)
			if err != nil {
				return "", err
			}
			switch f.Func {
			case port.AggSum:
				x = "sum(" + arg + ")"
			case port.AggMin:
				x = "min(" + arg + ")"
			case port.AggMax:
				x = "max(" + arg + ")"
			default:
				return "", fmt.Errorf("clickhouse: aggregate %d over a rollup", f.Func)
			}
		}
		sel = append(sel, x+" AS "+name)
		outer = append(outer, "m."+name+" AS "+name)
	}
	if len(sel) == 0 {
		sel = append(sel, "1 AS one")
	}
	// FINAL merges the parts' rows of a group: count() counts groups.
	main := "SELECT " + strings.Join(sel, ", ") + " FROM " + rollupTable(tenant, r.Name) + " FINAL" + where + group
	sql := "SELECT " + strings.Join(outer, ", ") + " FROM (" + main + ") m" + joins
	if q.Totals {
		return sql + " SETTINGS join_use_nulls = 1", nil
	}
	sql = "SELECT * FROM (" + sql + ")"
	if q.Having != nil {
		x, err := b.expr(q.Having)
		if err != nil {
			return "", err
		}
		sql += " WHERE coalesce(" + x + ", false)"
	}
	var order []string
	for _, k := range q.Sort {
		c := "k" + strconv.Itoa(k.Index)
		if k.Agg {
			c = "a" + strconv.Itoa(k.Index)
		}
		if k.Desc {
			order = append(order, c+" DESC NULLS FIRST")
		} else {
			order = append(order, c+" ASC NULLS LAST")
		}
	}
	for _, k := range gk {
		order = append(order, k+" ASC NULLS LAST")
	}
	if len(order) > 0 {
		sql += " ORDER BY " + strings.Join(order, ", ")
	}
	switch {
	case q.Page:
		if q.Cursor != "" {
			n, err := strconv.Atoi(strings.TrimPrefix(q.Cursor, "o:"))
			if err != nil || n < 0 {
				return "", errors.New("clickhouse: an invalid cursor")
			}
			b.offset = n
		}
		sql += " LIMIT " + strconv.Itoa(q.Size+1) + " OFFSET " + strconv.Itoa(b.offset)
	case q.Limit > 0:
		sql += " LIMIT " + strconv.Itoa(q.Limit)
	case q.Stream:
	default:
		sql += " LIMIT 101"
	}
	return sql + " SETTINGS join_use_nulls = 1", nil
}
