package mqtt

import (
	"errors"
	"testing"
)

func TestMQTTTopicToAMQPRoutingKey(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"single", "single"},
		{"sensors/room1/temp", "sensors.room1.temp"},
		{"/leading/slash", ".leading.slash"},
		{"trailing/slash/", "trailing.slash."},
		{"a//b", "a..b"},
	}
	for _, tc := range cases {
		if got := MQTTTopicToAMQPRoutingKey(tc.in); got != tc.want {
			t.Errorf("MQTTTopicToAMQPRoutingKey(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestAMQPRoutingKeyToMQTTTopic(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"single", "single"},
		{"sensors.room1.temp", "sensors/room1/temp"},
		{".leading.dot", "/leading/dot"},
		{"trailing.dot.", "trailing/dot/"},
		{"a..b", "a//b"},
	}
	for _, tc := range cases {
		if got := AMQPRoutingKeyToMQTTTopic(tc.in); got != tc.want {
			t.Errorf("AMQPRoutingKeyToMQTTTopic(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestMQTTFilterToAMQPBindingKey(t *testing.T) {
	validCases := []struct {
		in   string
		want string
	}{
		{"single", "single"},
		{"#", "#"},
		{"+", "*"},
		{"sensors/+/temp", "sensors.*.temp"},
		{"sensors/#", "sensors.#"},
		{"sensors/+/temp/#", "sensors.*.temp.#"},
		{"+/+/+", "*.*.*"},
		{"/a/+/b/#", ".a.*.b.#"},
		{"a/b/", "a.b."},
	}
	for _, tc := range validCases {
		got, err := MQTTFilterToAMQPBindingKey(tc.in)
		if err != nil {
			t.Errorf("MQTTFilterToAMQPBindingKey(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("MQTTFilterToAMQPBindingKey(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalidCases := []struct {
		in      string
		wantErr error
	}{
		{"", ErrInvalidTopicFilter},
		{"a\x00b", ErrInvalidTopicFilter},
		{"sensors/#/temp", ErrInvalidTopicFilter},
		{"#/#", ErrInvalidTopicFilter},
		{"sensors/a+b/temp", ErrInvalidTopicFilter},
		{"sensors/temp#", ErrInvalidTopicFilter},
		{"sensors/*/temp", ErrInvalidTopicFilter},
		{"sensors/a*b/temp", ErrInvalidTopicFilter},
		{"sensors/v1.0/temp", ErrInvalidTopicFilter},
		{"$SYS/#", ErrReservedTopicPrefix},
		{"$SYS/broker/clients", ErrReservedTopicPrefix},
		{"$share/workers/sensors/#", ErrReservedTopicPrefix},
	}
	for _, tc := range invalidCases {
		got, err := MQTTFilterToAMQPBindingKey(tc.in)
		if err == nil {
			t.Errorf("MQTTFilterToAMQPBindingKey(%q) = %q, want error %v", tc.in, got, tc.wantErr)
			continue
		}
		if !errors.Is(err, tc.wantErr) {
			t.Errorf("MQTTFilterToAMQPBindingKey(%q) err = %v, want errors.Is(_, %v)", tc.in, err, tc.wantErr)
		}
	}
}

func TestAMQPBindingKeyToMQTTFilter(t *testing.T) {
	validCases := []struct {
		in   string
		want string
	}{
		{"single", "single"},
		{"#", "#"},
		{"*", "+"},
		{"sensors.*.temp", "sensors/+/temp"},
		{"sensors.#", "sensors/#"},
		{"sensors.*.temp.#", "sensors/+/temp/#"},
		{"*.*.*", "+/+/+"},
		{".a.*.b.#", "/a/+/b/#"},
		{"a.b.", "a/b/"},
	}
	for _, tc := range validCases {
		got, err := AMQPBindingKeyToMQTTFilter(tc.in)
		if err != nil {
			t.Errorf("AMQPBindingKeyToMQTTFilter(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("AMQPBindingKeyToMQTTFilter(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalidCases := []struct {
		in      string
		wantErr error
	}{
		{"", ErrInvalidBindingKey},
		{"a\x00b", ErrInvalidBindingKey},
		{"#.temp", ErrInvalidBindingKey},
		{"sensors.#.temp", ErrInvalidBindingKey},
		{"sensors.a*b.temp", ErrInvalidBindingKey},
		{"sensors.a#b", ErrInvalidBindingKey},
		{"sensors.a+b", ErrInvalidBindingKey},
		{"sensors.a/b", ErrInvalidBindingKey},
		{"$SYS.#", ErrReservedTopicPrefix},
	}
	for _, tc := range invalidCases {
		got, err := AMQPBindingKeyToMQTTFilter(tc.in)
		if err == nil {
			t.Errorf("AMQPBindingKeyToMQTTFilter(%q) = %q, want error %v", tc.in, got, tc.wantErr)
			continue
		}
		if !errors.Is(err, tc.wantErr) {
			t.Errorf("AMQPBindingKeyToMQTTFilter(%q) err = %v, want errors.Is(_, %v)", tc.in, err, tc.wantErr)
		}
	}
}

func TestBridgeFilterRoundTrip(t *testing.T) {
	filters := []string{
		"telemetry/device-42/metrics",
		"telemetry/+/metrics",
		"telemetry/#",
		"telemetry/+/sub/#",
		"single",
		"#",
		"+",
	}
	for _, f := range filters {
		binding, err := MQTTFilterToAMQPBindingKey(f)
		if err != nil {
			t.Fatalf("MQTTFilterToAMQPBindingKey(%q): %v", f, err)
		}
		back, err := AMQPBindingKeyToMQTTFilter(binding)
		if err != nil {
			t.Fatalf("AMQPBindingKeyToMQTTFilter(%q): %v", binding, err)
		}
		if back != f {
			t.Errorf("round-trip mismatch: %q -> %q -> %q", f, binding, back)
		}
	}
}

func BenchmarkTopicTranslation(b *testing.B) {
	b.Run("MQTTTopicToAMQPRoutingKey", func(b *testing.B) {
		b.ReportAllocs()
		var out string
		for i := 0; i < b.N; i++ {
			out = MQTTTopicToAMQPRoutingKey("factory/zone-a/line-3/sensor-42/temperature")
		}
		_ = out
	})

	b.Run("AMQPRoutingKeyToMQTTTopic", func(b *testing.B) {
		b.ReportAllocs()
		var out string
		for i := 0; i < b.N; i++ {
			out = AMQPRoutingKeyToMQTTTopic("factory.zone-a.line-3.sensor-42.temperature")
		}
		_ = out
	})

	b.Run("MQTTFilterToAMQPBindingKey", func(b *testing.B) {
		b.ReportAllocs()
		var out string
		var err error
		for i := 0; i < b.N; i++ {
			out, err = MQTTFilterToAMQPBindingKey("factory/+/line-3/+/temperature/#")
		}
		if err != nil {
			b.Fatal(err)
		}
		_ = out
	})

	b.Run("AMQPBindingKeyToMQTTFilter", func(b *testing.B) {
		b.ReportAllocs()
		var out string
		var err error
		for i := 0; i < b.N; i++ {
			out, err = AMQPBindingKeyToMQTTFilter("factory.*.line-3.*.temperature.#")
		}
		if err != nil {
			b.Fatal(err)
		}
		_ = out
	})
}
