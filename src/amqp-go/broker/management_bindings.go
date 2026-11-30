package broker

// BindingView is the management view of one binding.
//
// Arguments is the raw AMQP field table; the management layer maps it to JSON
// and computes properties_key. Vhost is always "/" and is therefore not carried
// here.
type BindingView struct {
	Source          string // exchange name ("" is the default exchange)
	Destination     string // queue name or exchange name
	DestinationType string // "queue" | "exchange"
	RoutingKey      string
	Arguments       map[string]interface{}
}
