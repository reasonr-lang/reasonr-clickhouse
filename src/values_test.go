package clickhouse

import (
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// TestValues: each analytics kind's value goes to the driver and comes back
// as the engine's scalar; an identifier's text; a sum's plain value
// (compiler plan 0061, C2).
func TestValues(t *testing.T) {
	at := time.Date(2026, 12, 22, 1, 2, 3, 0, time.UTC)
	u := [16]byte{1, 2, 3}
	for _, c := range []struct {
		kind port.AnalyticsKind
		in   port.Scalar
	}{
		{port.AInt, int64(7)}, {port.AFloat, 1.5}, {port.ADecimal, "12.500000000000000000"}, {port.ABool, true},
		{port.ADate, at}, {port.ATimestamp, at}, {port.ADuration, int64(time.Second)}, {port.ATime, int64(time.Hour)},
		{port.AString, "x"}, {port.AEnum, "booked"}, {port.AUUID, u},
	} {
		v := chValue(port.AnalyticsColumn{Kind: c.kind}, true, c.in)
		got, err := scalarOf(c.kind, v)
		if err != nil || !reflect.DeepEqual(got, c.in) {
			t.Errorf("kind %d: %v → %#v → %#v %v", c.kind, c.in, v, got, err)
		}
		if chValue(port.AnalyticsColumn{Kind: c.kind}, false, c.in) != nil {
			t.Errorf("kind %d: an absent value", c.kind)
		}
		list := chValue(port.AnalyticsColumn{Kind: c.kind, List: true}, true, []port.Scalar{c.in, c.in})
		if reflect.ValueOf(list).Len() != 2 {
			t.Errorf("kind %d: a list %#v", c.kind, list)
		}
	}
	// What the driver may give besides its own types.
	for _, c := range []struct {
		kind port.AnalyticsKind
		in   any
		want port.Scalar
	}{
		{port.AInt, uint64(3), int64(3)}, {port.AInt, int32(3), int64(3)}, {port.AInt, uint32(3), int64(3)}, {port.AInt, uint8(3), int64(3)},
		{port.AInt, 3.0, int64(3)}, {port.AInt, decimal.NewFromInt(3), int64(3)},
		{port.AFloat, decimal.NewFromFloat(2.5), 2.5}, {port.AFloat, int64(2), 2.0}, {port.AFloat, uint64(2), 2.0},
		{port.ADecimal, int64(2), "2"}, {port.ADecimal, 2.5, "2.5"},
		{port.AUUID, uuid.UUID(u).String(), u},
	} {
		if got, err := scalarOf(c.kind, c.in); err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("kind %d from %T: %#v %v", c.kind, c.in, got, err)
		}
	}
	var none *int64
	if got, err := scalarOf(port.AInt, none); got != nil || err != nil {
		t.Errorf("a null: %v %v", got, err)
	}
	if _, err := scalarOf(port.ABool, "yes"); err == nil {
		t.Error("a string for a bool")
	}
	for in, want := range map[port.Scalar]string{u: uuid.UUID(u).String(), int64(42): "42", "code": "code"} {
		if got, err := idText(in); err != nil || got != want {
			t.Errorf("id %v: %q %v", in, got, err)
		}
	}
	if _, err := idText(1.5); err == nil {
		t.Error("a float identifier")
	}
	if plain(port.AInt, port.AggCount, int64(4)) != int64(4) || plain(port.ADecimal, port.AggSum, int64(4)).(decimal.Decimal).IntPart() != 4 ||
		plain(port.AFloat, port.AggSum, 1.5) != 1.5 || !plain(port.ADecimal, port.AggSum, "1.5").(decimal.Decimal).Equal(decimal.NewFromFloat(1.5)) {
		t.Error("plain values")
	}
}
