package cmd

import (
	"bytes"
	"encoding/binary"
	"math"
	"sync"

	dbm "github.com/cosmos/cosmos-db"
)

// iavlStorePrefix precedes each IAVL store's keys in application.db.
const iavlStorePrefix = "s/k:"

// sharedDB keeps the handle open when a per-request app is discarded.
//
// Every per-request app reloads each IAVL store, and IAVL scans the store's
// legacy root range on load. On pruned databases the roots are gone and the
// scan skips millions of deletion markers. IAVL never writes legacy roots
// again, so an empty range is remembered for the life of the worker.
type sharedDB struct {
	dbm.DB
	emptyLegacyRoots sync.Map
}

func (*sharedDB) Close() error { return nil }

func (d *sharedDB) Iterator(start, end []byte) (dbm.Iterator, error) {
	return d.iterate(start, end, d.DB.Iterator)
}

func (d *sharedDB) ReverseIterator(start, end []byte) (dbm.Iterator, error) {
	return d.iterate(start, end, d.DB.ReverseIterator)
}

func (d *sharedDB) iterate(start, end []byte, open func(start, end []byte) (dbm.Iterator, error)) (dbm.Iterator, error) {
	if !isLegacyRootRange(start, end) {
		return open(start, end)
	}
	key := [2]string{string(start), string(end)}
	if _, ok := d.emptyLegacyRoots.Load(key); ok {
		return emptyIterator{start: start, end: end}, nil
	}
	it, err := open(start, end)
	if err == nil && !it.Valid() && it.Error() == nil {
		d.emptyLegacyRoots.Store(key, struct{}{})
	}
	return it, err
}

// isLegacyRootRange matches the two ranges IAVL reads over a store's legacy
// root keys ('r' + version): the whole prefix and versions 1 to MaxInt64.
func isLegacyRootRange(start, end []byte) bool {
	if !bytes.HasPrefix(start, []byte(iavlStorePrefix)) {
		return false
	}
	slash := bytes.IndexByte(start[len(iavlStorePrefix):], '/')
	if slash < 0 {
		return false
	}
	p := len(iavlStorePrefix) + slash + 1
	if len(start) <= p || start[p] != 'r' || len(end) != len(start) || !bytes.Equal(end[:p], start[:p]) {
		return false
	}
	switch len(start) - p {
	case 1:
		return end[p] == 's'
	case 9:
		return end[p] == 'r' &&
			binary.BigEndian.Uint64(start[p+1:]) == 1 &&
			binary.BigEndian.Uint64(end[p+1:]) == math.MaxInt64
	}
	return false
}

type emptyIterator struct{ start, end []byte }

func (it emptyIterator) Domain() ([]byte, []byte) { return it.start, it.end }
func (emptyIterator) Valid() bool                 { return false }
func (emptyIterator) Next()                       { panic("iterator is empty") }
func (emptyIterator) Key() []byte                 { panic("iterator is empty") }
func (emptyIterator) Value() []byte               { panic("iterator is empty") }
func (emptyIterator) Error() error                { return nil }
func (emptyIterator) Close() error                { return nil }
