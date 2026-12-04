package snapshot

import (
	"crypto/sha256"
	"encoding/hex"

	"google.golang.org/protobuf/proto"

	base "github.com/Permify/permify/pkg/pb/base/v1"
)

// EncodePayload serializes the snapshot data and returns the bytes plus a
// SHA-256 checksum of those bytes.
func EncodePayload(data *base.SnapshotData) (payload []byte, checksum string, err error) {
	payload, err = proto.Marshal(data)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(payload)
	return payload, hex.EncodeToString(sum[:]), nil
}

// DecodePayload parses a snapshot payload produced by EncodePayload.
func DecodePayload(payload []byte) (*base.SnapshotData, error) {
	data := &base.SnapshotData{}
	if err := proto.Unmarshal(payload, data); err != nil {
		return nil, err
	}
	return data, nil
}

// ChecksumPayload returns the SHA-256 hex digest of payload.
func ChecksumPayload(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
