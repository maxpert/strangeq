package interfaces

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestInformationUnitParsesRabbitMQSpellings(t *testing.T) {
	cases := map[string]uint64{
		"0":          0,
		"1073741824": 1073741824,
		"1228MiB":    1228 << 20,
		"1228Mi":     1228 << 20,
		"2GiB":       2 << 30,
		"2gib":       2 << 30,
		"512KiB":     512 << 10,
		"512ki":      512 << 10,
		"3TiB":       3 << 40,
		"1PiB":       1 << 50,
		"2GB":        2_000_000_000,
		"2G":         2_000_000_000,
		"2g":         2_000_000_000,
		"5M":         5_000_000,
		"5mb":        5_000_000,
		"7k":         7_000,
		"7kB":        7_000,
		"1TB":        1_000_000_000_000,
		"1P":         1_000_000_000_000_000,
	}
	for in, want := range cases {
		var u InformationUnit
		if err := u.UnmarshalText([]byte(in)); err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if uint64(u) != want {
			t.Fatalf("%q = %d, want %d", in, u, want)
		}
	}
}

func TestInformationUnitRejectsWhatRabbitMQRejects(t *testing.T) {
	// RabbitMQ's pattern has no single-letter t/T and no "mi", "mB" or "1.5G".
	for _, in := range []string{"", "MiB", "1.5G", "-1", "10 MiB", "1t", "1T", "1mi", "1mB", "1XB", "20000000000000000000", "16384PiB"} {
		var u InformationUnit
		if err := u.UnmarshalText([]byte(in)); err == nil {
			t.Fatalf("%q parsed as %d, want an error", in, u)
		}
	}
}

// Every alternative of the pattern must have a multiplier; a missing one
// would silently parse as 0 bytes.
func TestInformationUnitEveryPatternUnitHasAMultiplier(t *testing.T) {
	expr := informationUnitPattern.String()
	alts := expr[strings.Index(expr, ")(")+2 : strings.LastIndex(expr, ")?$")]
	units := strings.Split(alts, "|")
	if len(units) != len(informationUnitMultipliers)-1 {
		t.Fatalf("pattern has %d units, table has %d", len(units), len(informationUnitMultipliers)-1)
	}
	for _, unit := range units {
		if informationUnitMultipliers[unit] == 0 {
			t.Fatalf("unit %q has no multiplier", unit)
		}
	}
}

func TestInformationUnitSurvivesJSONRoundTrip(t *testing.T) {
	type holder struct {
		Value  InformationUnit
		Absent *InformationUnit
	}
	v := InformationUnit(1228 << 20)
	in := holder{Value: 3 << 30, Absent: &v}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out holder
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal %s: %v", data, err)
	}
	if out.Value != in.Value || out.Absent == nil || *out.Absent != v {
		t.Fatalf("round trip changed the values: %s -> %+v", data, out)
	}
}
