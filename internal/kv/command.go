package kv

import (
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

func EncodeCommand(c *kvpb.Command) ([]byte, error) {
	return proto.Marshal(c)
}

func DecodeCommand(b []byte) (*kvpb.Command, error) {
	c := &kvpb.Command{}
	if err := proto.Unmarshal(b, c); err != nil {
		return nil, err
	}
	return c, nil
}

// MaxKeySize is well under badger's own limit, so a key we accept always fits
const MaxKeySize = 4096

var ErrBadKey = errors.New("key must be 1 to 4096 bytes")

// ValidKey says whether the store can hold key at all
func ValidKey(key string) error {
	if len(key) == 0 || len(key) > MaxKeySize {
		return ErrBadKey
	}
	return nil
}
