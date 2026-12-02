package mqtt

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
)

var peerPublishMagic = [5]byte{'S', 'Q', 'M', 'P', 1}

const maxPeerSharedTargets = 1 << 20

// EncodePeerPublish prepares the MQTT 5 packet for peers, with the RETAIN
// flag it was published with (Retain As Published at the receiver), inside the
// shared-target envelope when the origin selected shared members. An
// oversized envelope keeps regular fanout working by sending the plain packet.
//
//nolint:gocritic // Exported API takes a property snapshot consistent with the other publish entry points.
func EncodePeerPublish(
	topic string,
	payload []byte,
	qos byte,
	retain bool,
	props Properties,
	targets []SharedTarget,
) ([]byte, error) {
	packet := &PublishPacket{Topic: topic, Payload: payload, QoS: qos, Retain: retain, Properties: props}
	if qos > 0 {
		packet.PacketID = 1
	}
	plain, err := EncodePacket(packet, ProtocolMQTT50)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return plain, nil
	}
	envelope, err := encodePeerSharedTargets(plain, targets)
	if err != nil {
		return plain, nil
	}
	return envelope, nil
}

func encodePeerSharedTargets(plain []byte, targets []SharedTarget) ([]byte, error) {
	if len(targets) > maxPeerSharedTargets {
		return nil, errors.New("mqtt: too many peer shared targets")
	}
	var wire bytes.Buffer
	wire.Grow(len(peerPublishMagic) + 4 + len(plain))
	wire.Write(peerPublishMagic[:])
	// len(targets) is bounded by maxPeerSharedTargets above.
	_ = binary.Write(&wire, binary.BigEndian, uint32(len(targets))) // #nosec G115
	for _, target := range targets {
		if target.ClientID == "" || len(target.ClientID) > 0xffff || len(target.Filter) > 0xffff || target.QoS > 2 {
			return nil, errors.New("mqtt: invalid peer shared target")
		}
		_ = binary.Write(&wire, binary.BigEndian, uint16(len(target.ClientID))) // #nosec G115 -- bounded above.
		wire.WriteString(target.ClientID)
		_ = binary.Write(&wire, binary.BigEndian, uint16(len(target.Filter))) // #nosec G115 -- bounded above.
		wire.WriteString(target.Filter)
		wire.WriteByte(target.QoS)
		if wire.Len() > DefaultMaxPacketSize {
			return nil, errors.New("mqtt: peer shared target envelope exceeds maximum packet size")
		}
	}
	wire.Write(plain)
	if wire.Len() > DefaultMaxPacketSize {
		return nil, errors.New("mqtt: peer publication exceeds maximum packet size")
	}
	return wire.Bytes(), nil
}

// ReceivePeerPublish fans an authenticated cluster publication out to the
// local live deliveries: regular subscribers whose delivery is not queued by
// the origin, the shared members the origin selected, and ephemeral
// subscribers. Retained and queued routing remain origin-owned, and the
// publication must not be forwarded again.
func (s *Server) ReceivePeerPublish(ctx context.Context, wire []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.closed.Load() {
		return 0, nil
	}
	targets, mqttWire, err := decodePeerSharedTargets(wire)
	if err != nil {
		return 0, err
	}
	decoded, consumed, err := DecodePacket(mqttWire, ProtocolMQTT50, s.cfg.MaxPacketSize)
	if err != nil {
		return 0, err
	}
	packet, ok := decoded.(*PublishPacket)
	if !ok || consumed != len(mqttWire) || !IsValidTopicName(packet.Topic) {
		return 0, errors.New("invalid MQTT peer publication")
	}
	return s.routeLocalWithPublishBatch(packet.Topic, packet.Payload, packet.QoS, &packet.Properties, origin{retain: packet.Retain}, false, targets, true, nil)
}

func decodePeerSharedTargets(wire []byte) ([]SharedTarget, []byte, error) {
	if len(wire) < len(peerPublishMagic) || !bytes.Equal(wire[:len(peerPublishMagic)], peerPublishMagic[:]) {
		return nil, wire, nil
	}
	reader := bytes.NewReader(wire[len(peerPublishMagic):])
	var count uint32
	if err := binary.Read(reader, binary.BigEndian, &count); err != nil ||
		count > maxPeerSharedTargets ||
		int(count) > reader.Len()/6 { // #nosec G115 -- count is bounded to 1<<20 by the preceding condition.
		return nil, nil, errors.New("mqtt: invalid peer shared target count")
	}
	targets := make([]SharedTarget, 0, count)
	for range count {
		clientID, err := readPeerString(reader)
		if err != nil {
			return nil, nil, err
		}
		filter, err := readPeerString(reader)
		if err != nil {
			return nil, nil, err
		}
		qos, err := reader.ReadByte()
		if err != nil || clientID == "" || qos > 2 {
			return nil, nil, errors.New("mqtt: invalid peer shared target")
		}
		targets = append(targets, SharedTarget{ClientID: clientID, Filter: filter, QoS: qos})
	}
	if reader.Len() == 0 {
		return nil, nil, errors.New("mqtt: peer shared envelope has no publication")
	}
	return targets, wire[len(wire)-reader.Len():], nil
}

func readPeerString(reader *bytes.Reader) (string, error) {
	var size uint16
	if err := binary.Read(reader, binary.BigEndian, &size); err != nil {
		return "", errors.New("mqtt: truncated peer shared target")
	}
	if int(size) > reader.Len() {
		return "", errors.New("mqtt: truncated peer shared target")
	}
	buf := make([]byte, size)
	if _, err := reader.Read(buf); err != nil {
		return "", fmt.Errorf("mqtt: read peer shared target: %w", err)
	}
	return string(buf), nil
}
