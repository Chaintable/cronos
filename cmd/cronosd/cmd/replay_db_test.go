package cmd

import (
	"encoding/binary"
	"math"
	"testing"

	dbm "github.com/cosmos/cosmos-db"
	"github.com/stretchr/testify/require"
)

type countingDB struct {
	dbm.DB
	opens int
}

func (d *countingDB) Iterator(start, end []byte) (dbm.Iterator, error) {
	d.opens++
	return d.DB.Iterator(start, end)
}

func (d *countingDB) ReverseIterator(start, end []byte) (dbm.Iterator, error) {
	d.opens++
	return d.DB.ReverseIterator(start, end)
}

func legacyRoot(store string, version uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(iavlStorePrefix+store+"/r"), version)
}

func TestSharedDBRemembersEmptyLegacyRoots(t *testing.T) {
	base := &countingDB{DB: dbm.NewMemDB()}
	db := &sharedDB{DB: base}
	ranges := [][2][]byte{
		{legacyRoot("acc", 1), legacyRoot("acc", math.MaxInt64)},
		{[]byte(iavlStorePrefix + "acc/r"), []byte(iavlStorePrefix + "acc/s")},
	}
	for _, r := range ranges {
		for i := 0; i < 2; i++ {
			it, err := db.ReverseIterator(r[0], r[1])
			require.NoError(t, err)
			require.False(t, it.Valid())
			require.NoError(t, it.Close())
			it, err = db.Iterator(r[0], r[1])
			require.NoError(t, err)
			require.False(t, it.Valid())
			require.NoError(t, it.Close())
		}
	}
	// Each range is opened once, then served from memory in both directions.
	require.Equal(t, 2, base.opens)
}

func TestSharedDBKeepsReadingPresentLegacyRoots(t *testing.T) {
	base := &countingDB{DB: dbm.NewMemDB()}
	require.NoError(t, base.Set(legacyRoot("acc", 7), []byte{1}))
	db := &sharedDB{DB: base}
	for i := 0; i < 2; i++ {
		it, err := db.ReverseIterator(legacyRoot("acc", 1), legacyRoot("acc", math.MaxInt64))
		require.NoError(t, err)
		require.True(t, it.Valid())
		require.Equal(t, legacyRoot("acc", 7), it.Key())
		require.NoError(t, it.Close())
	}
	require.Equal(t, 2, base.opens)
}

func TestSharedDBDoesNotRememberOtherEmptyRanges(t *testing.T) {
	base := dbm.NewMemDB()
	db := &sharedDB{DB: base}
	start, end := []byte(iavlStorePrefix+"acc/f"), []byte(iavlStorePrefix+"acc/g")
	it, err := db.Iterator(start, end)
	require.NoError(t, err)
	require.False(t, it.Valid())
	require.NoError(t, it.Close())
	require.NoError(t, base.Set([]byte(iavlStorePrefix+"acc/fkey"), []byte{1}))
	it, err = db.Iterator(start, end)
	require.NoError(t, err)
	require.True(t, it.Valid())
	require.NoError(t, it.Close())
}

func TestIsLegacyRootRange(t *testing.T) {
	for name, tc := range map[string]struct {
		start, end []byte
		want       bool
	}{
		"versions":       {legacyRoot("evm", 1), legacyRoot("evm", math.MaxInt64), true},
		"prefix":         {[]byte("s/k:evm/r"), []byte("s/k:evm/s"), true},
		"other versions": {legacyRoot("evm", 2), legacyRoot("evm", math.MaxInt64), false},
		"other stores":   {legacyRoot("evm", 1), legacyRoot("acc", math.MaxInt64), false},
		"not iavl":       {[]byte("s/latest/r"), []byte("s/latest/s"), false},
		"fast nodes":     {[]byte("s/k:evm/f"), []byte("s/k:evm/g"), false},
		"nested r":       {[]byte("s/k:evm/fr"), []byte("s/k:evm/fs"), false},
		"no store":       {[]byte("s/k:r"), []byte("s/k:s"), false},
	} {
		require.Equal(t, tc.want, isLegacyRootRange(tc.start, tc.end), name)
	}
}
