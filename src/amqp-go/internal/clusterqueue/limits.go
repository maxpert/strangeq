package clusterqueue

import "math"

// MaxPublishEnvelopeBytes is the largest cluster header+body any queue can admit; the DLX reserve is a uint16.
const MaxPublishEnvelopeBytes = maxMessageBytes - math.MaxUint16
