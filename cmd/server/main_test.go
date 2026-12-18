package main

import "testing"

func TestParsePeers(t *testing.T) {
	r, c, err := parsePeers("n2=a:7002=a:8002, n3=b:7003=b:8003")
	if err != nil {
		t.Fatal(err)
	}
	if r["n2"] != "a:7002" || c["n3"] != "b:8003" || len(r) != 2 {
		t.Fatalf("got %v %v", r, c)
	}
	if _, _, err := parsePeers("n2=a:7002"); err == nil {
		t.Fatal("expected error for missing client addr")
	}
}
