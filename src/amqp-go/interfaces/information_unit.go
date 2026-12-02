package interfaces

import (
	"fmt"
	"math/bits"
	"regexp"
	"strconv"
)

// InformationUnit is a byte count that configuration may give as a plain
// integer or as a string with a unit, parsed exactly as RabbitMQ's
// rabbit_resource_monitor_misc:parse_information_unit does (v4.4.0): binary
// units (Ki, KiB, Mi, MiB, Gi, GiB, Ti, TiB, Pi, PiB, any case as RabbitMQ
// lists them) multiply by powers of 1024; decimal units (k, K, KB, kB, M, MB,
// G, GB, T, TB, P, PB) by powers of 1000, the Kubernetes convention RabbitMQ
// adopted in 3.13. One divergence: RabbitMQ multiplies PiB by 1024^4 * 2014,
// a typo for 1024^5; StrangeQ uses 1024^5.
type InformationUnit uint64

// informationUnitPattern is RabbitMQ's regex verbatim, so the accepted
// spellings are exactly RabbitMQ's.
var informationUnitPattern = regexp.MustCompile(
	`^([0-9]+)(kB|Ki|Mi|Gi|Ti|Pi|KB|MB|GB|TB|PB|kb|ki|mb|gb|tb|pb|Kb|Mb|Gb|Tb|Pb|kiB|KiB|MiB|GiB|TiB|PiB|kib|mib|gib|tib|pib|KIB|MIB|GIB|TIB|PIB|k|K|m|M|g|G|p|P)?$`)

// informationUnitMultipliers has one entry per unit the pattern accepts.
var informationUnitMultipliers = map[string]uint64{
	"": 1,

	"Ki": 1 << 10, "ki": 1 << 10, "kiB": 1 << 10, "KiB": 1 << 10, "kib": 1 << 10, "KIB": 1 << 10,
	"Mi": 1 << 20, "MiB": 1 << 20, "mib": 1 << 20, "MIB": 1 << 20,
	"Gi": 1 << 30, "GiB": 1 << 30, "gib": 1 << 30, "GIB": 1 << 30,
	"Ti": 1 << 40, "TiB": 1 << 40, "tib": 1 << 40, "TIB": 1 << 40,
	"Pi": 1 << 50, "PiB": 1 << 50, "pib": 1 << 50, "PIB": 1 << 50,

	"k": 1e3, "K": 1e3, "kB": 1e3, "KB": 1e3, "kb": 1e3, "Kb": 1e3,
	"m": 1e6, "M": 1e6, "MB": 1e6, "mb": 1e6, "Mb": 1e6,
	"g": 1e9, "G": 1e9, "GB": 1e9, "gb": 1e9, "Gb": 1e9,
	"TB": 1e12, "tb": 1e12, "Tb": 1e12,
	"p": 1e15, "P": 1e15, "PB": 1e15, "pb": 1e15, "Pb": 1e15,
}

// MarshalText writes the byte count as a plain integer, which UnmarshalText
// accepts, so a configuration survives a JSON or YAML round trip.
func (u InformationUnit) MarshalText() ([]byte, error) {
	return strconv.AppendUint(nil, uint64(u), 10), nil
}

// UnmarshalText parses a byte count with an optional RabbitMQ unit suffix.
func (u *InformationUnit) UnmarshalText(text []byte) error {
	m := informationUnitPattern.FindSubmatch(text)
	if m == nil {
		return fmt.Errorf("invalid information unit %q: want an integer with an optional unit such as MiB or GB", text)
	}
	n, err := strconv.ParseUint(string(m[1]), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid information unit %q: %w", text, err)
	}
	hi, v := bits.Mul64(n, informationUnitMultipliers[string(m[2])])
	if hi != 0 {
		return fmt.Errorf("invalid information unit %q: overflows 64 bits", text)
	}
	*u = InformationUnit(v)
	return nil
}
