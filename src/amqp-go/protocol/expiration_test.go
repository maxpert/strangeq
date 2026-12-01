package protocol

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The explanations are captured from rabbitmq:4.4.0 (channel.close reply text
// after "PRECONDITION_FAILED - "). A {Tag, Value} reason that would end past
// column 78 breaks after the tag and indents the value one past the brace.
func TestParseExpirationMatchesRabbitMQ(t *testing.T) {
	x := func(n int) string { return strings.Repeat("x", n) }
	zeros := func(n int) string { return strings.Repeat("0", n) }
	for expiration, want := range map[string]string{
		"abc":                  "no_integer",
		"":                     "no_integer",
		" 5":                   "no_integer",
		"+":                    "no_integer",
		"-":                    "no_integer",
		"5x":                   `{leftover_string,"x"}`,
		"1_000":                `{leftover_string,"_000"}`,
		"5\t":                  `{leftover_string,"\t"}`,
		"5\x1b":                `{leftover_string,"\e"}`,
		"5\\":                  `{leftover_string,"\\"}`,
		"5\"":                  `{leftover_string,"\""}`,
		"5\x01":                "{leftover_string,[1]}",
		"5\x7f":                "{leftover_string,[127]}",
		"5\xc3\xa9":            `{leftover_string,"Ã©"}`,
		"-1":                   "{value_negative,-1}",
		"-0005":                "{value_negative,-5}",
		"315360000001":         "{value_too_large,315360000001}",
		"999999999999999999":   "{value_too_large,999999999999999999}",
		"9999999999999999999":  "{value_too_large,\n" + strings.Repeat(" ", 43) + "9999999999999999999}",
		"5" + x(17):            `{leftover_string,"` + x(17) + `"}`,
		"5" + x(36):            "{leftover_string,\n" + strings.Repeat(" ", 61) + `"` + x(36) + `"}`,
		"99999999999999999999": "{value_too_large,\n" + strings.Repeat(" ", 44) + "99999999999999999999}",
		// Leading zeros do not count toward the int64 fast path, and the
		// printed value has none.
		"-" + zeros(21) + "1":             "{value_negative,-1}",
		"100000000000000000":              "{value_too_large,100000000000000000}",
		zeros(18) + "1" + zeros(18):       "{value_too_large,\n" + strings.Repeat(" ", 61) + "1" + zeros(18) + "}",
		"-" + zeros(18) + "1" + zeros(18): "{value_negative,\n" + strings.Repeat(" ", 62) + "-1" + zeros(18) + "}",
		// The column restarts after a newline and jumps to a tab stop on a tab
		// (live pr2 E11, E15: RabbitMQ indents 74 and 88).
		"5\n" + x(70): "{leftover_string,\n" + strings.Repeat(" ", 74) + `"\n` + x(70) + `"}`,
		"5\t" + x(60): "{leftover_string,\n" + strings.Repeat(" ", 88) + `"\t` + x(60) + `"}`,
	} {
		_, err := ParseExpiration(expiration)
		require.EqualError(t, err, "invalid expiration '"+expiration+"': "+want, "%q", expiration)
	}
	for expiration, want := range map[string]int64{"0": 0, "007": 7, "+5": 5, "-0": 0, "315360000000": MaxExpirationMillis,
		zeros(27) + "7": 7, "-" + zeros(30): 0, "+" + zeros(20) + "315360000000": MaxExpirationMillis} {
		got, err := ParseExpiration(expiration)
		require.NoError(t, err, expiration)
		require.Equal(t, want, got, expiration)
	}
}

// A parsed expiration is recorded on the message, so the publish path reads it
// without parsing again; an empty or cleared expiration has none.
func TestMessageExpirationMillis(t *testing.T) {
	m := &Message{Expiration: "60000"}
	ms, ok := m.ExpirationMillis()
	require.True(t, ok)
	require.EqualValues(t, 60000, ms, "parsed when nobody recorded it")
	m.SetExpirationMillis(5)
	ms, ok = m.ExpirationMillis()
	require.True(t, ok)
	require.EqualValues(t, 5, ms, "the recorded value is used, not a second parse")
	clone := *m
	clone.Expiration = ""
	_, ok = clone.ExpirationMillis()
	require.False(t, ok, "clearing Expiration drops the recorded value")
	_, ok = (&Message{Expiration: "abc"}).ExpirationMillis()
	require.False(t, ok)
}

// BenchmarkParseExpiration: a valid expiration parses with no allocation, at
// no more than strconv.ParseInt (the parse this replaced) costs.
func BenchmarkParseExpiration(b *testing.B) {
	for _, expiration := range []string{"60000", "315360000000"} {
		b.Run("ParseExpiration/"+expiration, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseExpiration(expiration); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("strconv.ParseInt/"+expiration, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := strconv.ParseInt(expiration, 10, 64); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	b.Run("ExpirationMillis/recorded", func(b *testing.B) {
		m := &Message{Expiration: "60000"}
		m.SetExpirationMillis(60000)
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := m.ExpirationMillis(); !ok {
				b.Fatal("no expiration")
			}
		}
	})
}
