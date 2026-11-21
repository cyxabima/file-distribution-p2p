package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/cyxabima/minimal-p2p-library-in-go/p2p"
)

const (
	MsgBitfield     byte = 0x01
	MsgHave         byte = 0x02
	MsgRequest      byte = 0x03
	MsgPiece        byte = 0x04
	MsgGetBlueprint byte = 0x05
	MsgBlueprint    byte = 0x06
)

// V2 adds a raw info hash to every app message so one TCP connection can carry
// several files. V1 peers fail the handshake instead of mis-parsing frames.
var MagicProtocolString = []byte("COMPSTEMS_P2P_V2")

// infoHashBytes is the on-wire form of Blueprint.InfoHash (which is hex text).
const (
	infoHashBytes = sha256.Size
	wireHeaderLen = 1 + infoHashBytes // message type + raw info hash
)

// wireMessage is a parsed app message. Type stays in Payload[0] for the p2p
// library; the rest of the framing belongs to this layer.
type wireMessage struct {
	Type byte
	Hash string
	Body []byte
}

func decodeInfoHash(hash string) ([]byte, error) {
	raw, err := hex.DecodeString(hash)
	if err != nil || len(raw) != infoHashBytes {
		return nil, fmt.Errorf("invalid info hash %q", hash)
	}
	return raw, nil
}

// isHexPrefix reports whether s is a non-empty hexadecimal string. It is used
// to reject garbage before trying to resolve a short info hash prefix.
func isHexPrefix(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !strings.ContainsRune("0123456789abcdefABCDEF", r) {
			return false
		}
	}
	return true
}

// makePayload builds [type][hash 32B][body].
func makePayload(msgType byte, hash string, body []byte) ([]byte, error) {
	raw, err := decodeInfoHash(hash)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, wireHeaderLen+len(body))
	payload[0] = msgType
	copy(payload[1:], raw)
	copy(payload[wireHeaderLen:], body)
	return payload, nil
}

// parsePayload is the inverse of makePayload. It rejects truncated frames so
// handlers never index past the header.
func parsePayload(payload []byte) (wireMessage, error) {
	if len(payload) < wireHeaderLen {
		return wireMessage{}, fmt.Errorf("app message too short: %d bytes", len(payload))
	}
	return wireMessage{
		Type: payload[0],
		Hash: hex.EncodeToString(payload[1:wireHeaderLen]),
		Body: payload[wireHeaderLen:],
	}, nil
}

// indexBody encodes a chunk index for MsgRequest / MsgHave / MsgPiece.
func indexBody(index uint32) []byte {
	body := make([]byte, 4)
	binary.BigEndian.PutUint32(body, index)
	return body
}

// ProtocolHandshake exchanges the magic string with the remote peer
func ProtocolHandshake(peer p2p.Peer) error {
	if err := peer.Send(MagicProtocolString); err != nil {
		return err
	}

	payload, err := peer.Receive()
	if err != nil {
		return err
	}

	if !bytes.Equal(payload, MagicProtocolString) {
		return fmt.Errorf("invalid protocol handshake from %s", peer.RemoteAddr())
	}

	return nil
}

// NOTE:
// The handshake is symmetric: both sides write their magic first and then read
// the peer's. Writing first is required because both nodes run this function.
