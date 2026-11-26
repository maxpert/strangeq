package clusterraft

import (
	"encoding/binary"
	"errors"
	"strings"
)

const snapshotTokenMagic = "SQTOKEN1"

// snapshotToken stands in for a snapshot blob inside a MsgSnap. The sender
// streams the blob out of band, so Raft never carries the state itself.
type snapshotToken struct {
	group, sender, index, term uint64
	blob                       string
	size, checksum             uint32
}

const snapshotTokenFixedBytes = len(snapshotTokenMagic) + 4*8 + 2*4 + 2

func IsSnapshotToken(data []byte) bool {
	return len(data) >= len(snapshotTokenMagic) && string(data[:len(snapshotTokenMagic)]) == snapshotTokenMagic
}

func encodeSnapshotToken(t snapshotToken) []byte {
	out := make([]byte, 0, snapshotTokenFixedBytes+len(t.blob))
	out = append(out, snapshotTokenMagic...)
	out = binary.BigEndian.AppendUint64(out, t.group)
	out = binary.BigEndian.AppendUint64(out, t.sender)
	out = binary.BigEndian.AppendUint64(out, t.index)
	out = binary.BigEndian.AppendUint64(out, t.term)
	out = binary.BigEndian.AppendUint32(out, t.size)
	out = binary.BigEndian.AppendUint32(out, t.checksum)
	out = binary.BigEndian.AppendUint16(out, uint16(len(t.blob)))
	return append(out, t.blob...)
}

var errInvalidSnapshotToken = errors.New("invalid raft snapshot token")

func decodeSnapshotToken(data []byte) (snapshotToken, error) {
	if !IsSnapshotToken(data) || len(data) < snapshotTokenFixedBytes {
		return snapshotToken{}, errInvalidSnapshotToken
	}
	at := len(snapshotTokenMagic)
	t := snapshotToken{
		group:  binary.BigEndian.Uint64(data[at:]),
		sender: binary.BigEndian.Uint64(data[at+8:]),
		index:  binary.BigEndian.Uint64(data[at+16:]),
		term:   binary.BigEndian.Uint64(data[at+24:]),
	}
	t.size = binary.BigEndian.Uint32(data[at+32:])
	t.checksum = binary.BigEndian.Uint32(data[at+36:])
	nameLen := int(binary.BigEndian.Uint16(data[at+40:]))
	name := data[snapshotTokenFixedBytes:]
	if len(name) != nameLen || nameLen == 0 || t.index == 0 || t.term == 0 || t.size == 0 ||
		!strings.HasPrefix(string(name), journalSnapshotPrefix) || strings.ContainsAny(string(name), "/\\\x00") {
		return snapshotToken{}, errInvalidSnapshotToken
	}
	t.blob = string(name)
	return t, nil
}
