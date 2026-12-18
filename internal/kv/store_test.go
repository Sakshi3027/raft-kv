package kv

import "testing"

func TestStore(t *testing.T) {
	s, err := Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, found, _ := s.Get("missing"); found {
		t.Fatal("found a key that was never set")
	}
	if err := s.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	v, found, err := s.Get("a")
	if err != nil || !found || string(v) != "1" {
		t.Fatalf("get a = %q %v %v", v, found, err)
	}
	if err := s.Put("a", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := s.Get("a"); string(v) != "2" {
		t.Fatalf("overwrite didn't stick, got %q", v)
	}
	if err := s.Delete("a"); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := s.Get("a"); found {
		t.Fatal("key still there after delete")
	}
	if err := s.Delete("never-existed"); err != nil {
		t.Fatalf("delete of missing key: %v", err)
	}
}

func TestStoreOnDisk(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.Put("k", []byte("v"))
	s.Close()

	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v, found, _ := s.Get("k"); !found || string(v) != "v" {
		t.Fatalf("value lost after reopen: %q %v", v, found)
	}
}
