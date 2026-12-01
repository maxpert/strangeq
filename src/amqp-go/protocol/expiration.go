package protocol

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// MaxExpirationMillis is the largest per-message expiration RabbitMQ accepts:
// ten years in milliseconds (rabbit_misc:check_expiry/1).
const MaxExpirationMillis = 315_360_000_000

// ExpirationError is a malformed expiration property. Its Error text is
// RabbitMQ's precondition_failed explanation, "invalid expiration '~ts': ~tp"
// (rabbit_channel.erl check_expiration_header/1), with the reason printed as
// Erlang's ~tp prints it.
type ExpirationError struct {
	Expiration string
	reason     erlangTuple
}

func (e *ExpirationError) Error() string {
	prefix := "invalid expiration '" + e.Expiration + "': "
	return prefix + e.reason.pretty(erlangColumn(prefix))
}

// erlangColumn is the column io_lib_format reaches after printing s, which is
// where the pretty-printed ~tp starts: a newline returns to column 0, a tab
// moves to the next multiple of 8, any other character advances one
// (io_lib_format.erl indentation/2).
func erlangColumn(s string) int {
	col := 0
	for _, r := range s {
		switch r {
		case '\n':
			col = 0
		case '\t':
			col = (col + 8) / 8 * 8
		default:
			col++
		}
	}
	return col
}

// ParseExpiration parses the expiration property the way RabbitMQ's
// rabbit_basic:parse_expiration/1 does: string:to_integer/1 (an optional sign
// and decimal digits, nothing left over), then rabbit_misc:check_expiry/1
// (0 to MaxExpirationMillis). Anything else is an *ExpirationError, which a
// publish answers with 406 PRECONDITION_FAILED.
//
// It does not allocate unless it fails. Erlang integers are unbounded, but n
// keeps only the first 18 significant digits: that cannot overflow, and with
// more digits n is already past MaxExpirationMillis. The reason prints the
// value with its sign and no leading zeros, so the digits are its text.
func ParseExpiration(expiration string) (int64, error) {
	i, negative := 0, false
	if expiration != "" && (expiration[0] == '+' || expiration[0] == '-') {
		i, negative = 1, expiration[0] == '-'
	}
	start := i
	for i < len(expiration) && expiration[i] == '0' {
		i++
	}
	significant := i
	var n int64
	for i < len(expiration) && expiration[i] >= '0' && expiration[i] <= '9' {
		if i-significant < 18 {
			n = n*10 + int64(expiration[i]-'0')
		}
		i++
	}
	if i == start {
		return 0, &ExpirationError{Expiration: expiration, reason: erlangTuple{atom: "no_integer"}}
	}
	if i != len(expiration) {
		return 0, &ExpirationError{Expiration: expiration, reason: erlangTuple{atom: "leftover_string", value: erlangString(expiration[i:])}}
	}
	digits := expiration[significant:]
	switch {
	case negative && digits != "": // -0 is 0
		return 0, &ExpirationError{Expiration: expiration, reason: erlangTuple{atom: "value_negative", value: "-" + digits}}
	case n > MaxExpirationMillis:
		return 0, &ExpirationError{Expiration: expiration, reason: erlangTuple{atom: "value_too_large", value: digits}}
	}
	return n, nil
}

// SetExpirationMillis records ms, which ParseExpiration just returned for
// m.Expiration, so the publish path does not parse it a second time.
func (m *Message) SetExpirationMillis(ms int64) {
	m.expirationMS, m.expirationParsed = ms, true
}

// ExpirationMillis returns the per-message TTL in milliseconds and whether the
// message has one: the value SetExpirationMillis recorded, or Expiration
// parsed here for a message nobody parsed. An empty Expiration has none, which
// is how a copy that clears it (dead-lettering) drops a recorded value. A
// malformed one has none either; every publish path refuses it first.
func (m *Message) ExpirationMillis() (int64, bool) {
	if m.Expiration == "" {
		return 0, false
	}
	if m.expirationParsed {
		return m.expirationMS, true
	}
	ms, err := ParseExpiration(m.Expiration)
	return ms, err == nil
}

// erlangTuple is an error reason: a bare atom, or {atom, value} with value
// already printed as an Erlang term.
type erlangTuple struct {
	atom, value string
}

// pretty prints the reason as io_lib_pretty does at column col: a tuple that
// would end past column 78 breaks after its first element and indents the
// second under it.
func (t erlangTuple) pretty(col int) string {
	if t.value == "" {
		return t.atom
	}
	flat := "{" + t.atom + "," + t.value + "}"
	if col+utf8.RuneCountInString(flat) <= 78 {
		return flat
	}
	return "{" + t.atom + ",\n" + strings.Repeat(" ", col+1) + t.value + "}"
}

// erlangString prints the bytes of s as ~tp prints the list
// binary_to_list/1 makes of them: a quoted string when every byte is a
// printable Latin-1 character, otherwise a list of integers.
func erlangString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c == '\n':
			b.WriteString(`\n`)
		case c == '\r':
			b.WriteString(`\r`)
		case c == '\t':
			b.WriteString(`\t`)
		case c == '\v':
			b.WriteString(`\v`)
		case c == '\b':
			b.WriteString(`\b`)
		case c == '\f':
			b.WriteString(`\f`)
		case c == 0x1b:
			b.WriteString(`\e`)
		case c >= 32 && c <= 126 || c >= 160:
			b.WriteRune(rune(c))
		default:
			list := make([]string, len(s))
			for j := 0; j < len(s); j++ {
				list[j] = fmt.Sprint(s[j])
			}
			return "[" + strings.Join(list, ",") + "]"
		}
	}
	b.WriteByte('"')
	return b.String()
}
