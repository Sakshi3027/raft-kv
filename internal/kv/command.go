package kv

import (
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
