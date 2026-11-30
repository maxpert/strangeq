//go:generate go run github.com/tinylib/msgp@v1.6.5 -file wire.go -o wire_gen.go -io=false -tests=false -unexported

package clustermqtt

// Every field is declared on its own line: msgp drops the tag and limit= of a field declared
// together with another (`A, B T`). All repeated fields use bounded list types declared in
// wire_bounded.go so msgp calls their UnmarshalMsg rather than allocating unbounded slices.

type willWire struct {
	Topic            string `msg:"t"`
	Payload          []byte `msg:"p,omitempty"`
	QoS              byte   `msg:"q,omitempty"`
	Retain           bool   `msg:"r,omitempty"`
	DelayIntervalSec uint32 `msg:"d,omitempty"`
	PayloadFormat    byte   `msg:"f,omitempty"`
	HasPayloadFormat bool   `msg:"hf,omitempty"`
	ContentType      string `msg:"ct,omitempty"`
	ResponseTopic    string `msg:"rt,omitempty"`
	CorrelationData  []byte `msg:"cd,omitempty"`
}

type subscriptionWire struct {
	Filter            string `msg:"f"`
	QoS               byte   `msg:"q,omitempty"`
	NoLocal           bool   `msg:"nl,omitempty"`
	RetainAsPublished bool   `msg:"rp,omitempty"`
	RetainHandling    byte   `msg:"rh,omitempty"`
	SubID             uint32 `msg:"si,omitempty"`
}

type sessionWire struct {
	ClientID         string           `msg:"c"`
	OwnerNodeID      uint64           `msg:"o"`
	Epoch            uint64           `msg:"e"`
	CleanSession     bool             `msg:"cs,omitempty"`
	Connected        bool             `msg:"cn,omitempty"`
	SessionExpiryNS  int64            `msg:"se,omitempty"`
	DisconnectedAtNS int64            `msg:"da,omitempty"`
	Will             *willWire        `msg:"w,omitempty"`
	Subscriptions    subscriptionList `msg:"s,omitempty"`
	QoS2InboundPIDs  uint16List       `msg:"p,omitempty"`
	UpdatedAtNS      int64            `msg:"u,omitempty"`
}

type retainedWire struct {
	Topic            string `msg:"t"`
	Payload          []byte `msg:"p"`
	QoS              byte   `msg:"q,omitempty"`
	ExpiresAtNS      int64  `msg:"x,omitempty"`
	PayloadFormat    byte   `msg:"f,omitempty"`
	HasPayloadFormat bool   `msg:"hf,omitempty"`
	ContentType      string `msg:"ct,omitempty"`
	ResponseTopic    string `msg:"rt,omitempty"`
	CorrelationData  []byte `msg:"cd,omitempty"`
	UpdatedAtNS      int64  `msg:"u,omitempty"`
}

type claimSessionWire struct {
	ClientID        string    `msg:"c"`
	OwnerNodeID     uint64    `msg:"o"`
	CleanSession    bool      `msg:"cs,omitempty"`
	SessionExpiryNS int64     `msg:"se,omitempty"`
	Will            *willWire `msg:"w,omitempty"`
	NowUnixNS       int64     `msg:"n,omitempty"`
}

type disconnectSessionWire struct {
	ClientID                 string `msg:"c"`
	Epoch                    uint64 `msg:"e"`
	NowUnixNS                int64  `msg:"n,omitempty"`
	ClearWill                bool   `msg:"cw,omitempty"`
	HasSessionExpiryOverride bool   `msg:"ho,omitempty"`
	SessionExpiryNS          int64  `msg:"se,omitempty"`
}

type setSubscriptionWire struct {
	ClientID     string           `msg:"c"`
	Epoch        uint64           `msg:"e,omitempty"`
	Subscription subscriptionWire `msg:"s"`
	NowUnixNS    int64            `msg:"n,omitempty"`
}

type removeSubscriptionWire struct {
	ClientID  string `msg:"c"`
	Epoch     uint64 `msg:"e,omitempty"`
	Filter    string `msg:"f"`
	NowUnixNS int64  `msg:"n,omitempty"`
}

type qos2InboundWire struct {
	ClientID  string `msg:"c"`
	Epoch     uint64 `msg:"e,omitempty"`
	PacketID  uint16 `msg:"p"`
	NowUnixNS int64  `msg:"n,omitempty"`
}

type setRetainedWire struct {
	Topic            string `msg:"t"`
	Payload          []byte `msg:"p,omitempty"`
	QoS              byte   `msg:"q,omitempty"`
	ExpiresAtNS      int64  `msg:"x,omitempty"`
	PayloadFormat    byte   `msg:"f,omitempty"`
	HasPayloadFormat bool   `msg:"hf,omitempty"`
	ContentType      string `msg:"ct,omitempty"`
	ResponseTopic    string `msg:"rt,omitempty"`
	CorrelationData  []byte `msg:"cd,omitempty"`
	NowUnixNS        int64  `msg:"n,omitempty"`
}

type expireWire struct {
	NowUnixNS int64 `msg:"n"`
}

type commandWire struct {
	Op                 uint8                   `msg:"op"`
	ClaimSession       *claimSessionWire       `msg:"cs,omitempty"`
	DisconnectSession  *disconnectSessionWire  `msg:"ds,omitempty"`
	SetSubscription    *setSubscriptionWire    `msg:"ss,omitempty"`
	RemoveSubscription *removeSubscriptionWire `msg:"rs,omitempty"`
	RecordQoS2Inbound  *qos2InboundWire        `msg:"rq,omitempty"`
	ReleaseQoS2Inbound *qos2InboundWire        `msg:"lq,omitempty"`
	SetRetained        *setRetainedWire        `msg:"sr,omitempty"`
	Expire             *expireWire             `msg:"ex,omitempty"`
}

type replyWire struct {
	Epoch           uint64           `msg:"e"`
	Error           string           `msg:"err,omitempty"`
	SessionEpoch    uint64           `msg:"se,omitempty"`
	PrevOwnerNodeID uint64           `msg:"po,omitempty"`
	PrevEpoch       uint64           `msg:"pe,omitempty"`
	PrevConnected   bool             `msg:"pc,omitempty"`
	SessionPresent  bool             `msg:"sp,omitempty"`
	SessionDeleted  bool             `msg:"sd,omitempty"`
	Fenced          bool             `msg:"f,omitempty"`
	Duplicate       bool             `msg:"d,omitempty"`
	ExpiredSessions uint32           `msg:"es,omitempty"`
	ExpiredRetained uint32           `msg:"er,omitempty"`
	Subscriptions   subscriptionList `msg:"subs,omitempty"`
	QoS2InboundPIDs uint16List       `msg:"pids,omitempty"`
}

type snapshotWire struct {
	Version  uint16       `msg:"v"`
	Epoch    uint64       `msg:"e"`
	Sessions sessionList  `msg:"s,omitempty"`
	Retained retainedList `msg:"r,omitempty"`
}
