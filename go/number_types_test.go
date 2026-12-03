package oracle

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

func TestParseNumberTypes(t *testing.T) {
	m, err := parseNumberTypes(`{"eventid":"int64","Rate":"decimal(12,4)","x":"string","y":"float64"}`)
	if err != nil {
		t.Fatal(err)
	}
	if m["EVENTID"] != arrow.PrimitiveTypes.Int64 || m["X"] != arrow.BinaryTypes.String || m["Y"] != arrow.PrimitiveTypes.Float64 {
		t.Errorf("%v", m)
	}
	if d, ok := m["RATE"].(*arrow.Decimal128Type); !ok || d.Precision != 12 || d.Scale != 4 {
		t.Errorf("RATE %v", m["RATE"])
	}
	for _, bad := range []string{`[1]`, `{"a":"number"}`, `{"a":"decimal(39,0)"}`, `{"a":"decimal(5,6)"}`} {
		if _, err := parseNumberTypes(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	if m, err := parseNumberTypes(""); err != nil || m != nil {
		t.Error("empty")
	}
}
