package kv

import (
	"testing"

	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

func TestCommandRoundTrip(t *testing.T) {
	in := &kvpb.Command{Op: kvpb.Command_DELETE, Key: "user:1", ClientId: "c1", Seq: 7}
	b, err := EncodeCommand(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeCommand(b)
	if err != nil {
		t.Fatal(err)
	}
	if out.Op != in.Op || out.Key != in.Key || out.ClientId != in.ClientId || out.Seq != in.Seq {
		t.Fatalf("got %+v, want %+v", out, in)
	}

	if _, err := DecodeCommand([]byte{0xff, 0xff}); err == nil {
		t.Fatal("expected error on garbage input")
	}
}
