// Package storage keeps raft's durable state (term, vote, log, snapshot) in
// badger. it's a separate db from the kv data on purpose.
package storage

import (
	"encoding/binary"
	"errors"

	badger "github.com/dgraph-io/badger/v4"
	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

var (
	keyState    = []byte("state")
	keySnapMeta = []byte("snap/meta")
	keySnapData = []byte("snap/data")
	logPrefix   = []byte("log/")
)

func logKey(index uint64) []byte {
	k := make([]byte, len(logPrefix)+8)
	copy(k, logPrefix)
	binary.BigEndian.PutUint64(k[len(logPrefix):], index) // big endian so keys sort by index
	return k
}

type Badger struct {
	db *badger.DB
}

// Open opens raft storage in dir, "" = in-memory
func Open(dir string) (*Badger, error) {
	opts := badger.DefaultOptions(dir).WithLogger(nil).WithSyncWrites(true)
	if dir == "" {
		opts = badger.DefaultOptions("").WithInMemory(true).WithLogger(nil)
	}
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &Badger{db: db}, nil
}

func (b *Badger) Close() error { return b.db.Close() }

func (b *Badger) SaveState(term uint64, votedFor string) error {
	v := make([]byte, 8+len(votedFor))
	binary.BigEndian.PutUint64(v, term)
	copy(v[8:], votedFor)
	return b.db.Update(func(txn *badger.Txn) error { return txn.Set(keyState, v) })
}

func (b *Badger) LoadState() (term uint64, votedFor string, err error) {
	err = b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(keyState)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			term = binary.BigEndian.Uint64(v)
			votedFor = string(v[8:])
			return nil
		})
	})
	return term, votedFor, err
}

// AppendLog writes entries, replacing any existing entry at the same index
func (b *Badger) AppendLog(entries []*raftpb.LogEntry) error {
	wb := b.db.NewWriteBatch()
	defer wb.Cancel()
	for _, e := range entries {
		v, err := proto.Marshal(e)
		if err != nil {
			return err
		}
		if err := wb.Set(logKey(e.Index), v); err != nil {
			return err
		}
	}
	return wb.Flush()
}

// TruncateLog deletes from and everything after it
func (b *Badger) TruncateLog(from uint64) error {
	return b.deleteLog(func(idx uint64) bool { return idx >= from })
}

// CompactLog deletes upto and everything before it (it's in a snapshot now)
func (b *Badger) CompactLog(upto uint64) error {
	return b.deleteLog(func(idx uint64) bool { return idx <= upto })
}

func (b *Badger) deleteLog(match func(uint64) bool) error {
	var keys [][]byte
	err := b.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(logPrefix); it.ValidForPrefix(logPrefix); it.Next() {
			k := it.Item().KeyCopy(nil)
			if match(binary.BigEndian.Uint64(k[len(logPrefix):])) {
				keys = append(keys, k)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	wb := b.db.NewWriteBatch()
	defer wb.Cancel()
	for _, k := range keys {
		if err := wb.Delete(k); err != nil {
			return err
		}
	}
	return wb.Flush()
}

func (b *Badger) LoadLog() ([]*raftpb.LogEntry, error) {
	var out []*raftpb.LogEntry
	err := b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(logPrefix); it.ValidForPrefix(logPrefix); it.Next() {
			e := &raftpb.LogEntry{}
			if err := it.Item().Value(func(v []byte) error { return proto.Unmarshal(v, e) }); err != nil {
				return err
			}
			out = append(out, e)
		}
		return nil
	})
	return out, err
}

func (b *Badger) SaveSnapshot(index, term uint64, data []byte) error {
	meta := make([]byte, 16)
	binary.BigEndian.PutUint64(meta, index)
	binary.BigEndian.PutUint64(meta[8:], term)
	return b.db.Update(func(txn *badger.Txn) error {
		if err := txn.Set(keySnapData, data); err != nil {
			return err
		}
		return txn.Set(keySnapMeta, meta)
	})
}

// LoadSnapshot returns index 0 if there's no snapshot yet
func (b *Badger) LoadSnapshot() (index, term uint64, data []byte, err error) {
	err = b.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(keySnapMeta)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		meta, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		index, term = binary.BigEndian.Uint64(meta), binary.BigEndian.Uint64(meta[8:])
		item, err = txn.Get(keySnapData)
		if err != nil {
			return err
		}
		data, err = item.ValueCopy(nil)
		return err
	})
	return index, term, data, err
}
