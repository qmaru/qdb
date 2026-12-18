package badger_test

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qmaru/qdb/badger"
)

func newMemDB(name string) (*badger.BadgerDB, error) {
	db := badger.New(name, nil)
	db.SetMemoryMode(true)
	db.SetLogger(nil)
	if _, err := db.Connect(); err != nil {
		return nil, err
	}
	return db, nil
}

func BenchmarkBadger(b *testing.B) {
	db, err := newMemDB("qmaru_base")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte("qmaru"), []byte("best"))
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for b.Loop() {
		if err := db.View(func(txn *badger.Txn) error {
			item, err := txn.Get([]byte("qmaru"))
			if err != nil {
				return err
			}
			_, err = item.ValueCopy(nil)
			return err
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBadger_Write(b *testing.B) {
	db, err := newMemDB("qmaru_write")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		key := []byte("key_write_" + strconv.Itoa(i))
		val := []byte("value_write_" + strconv.Itoa(i))
		if err := db.Update(func(txn *badger.Txn) error {
			return txn.Set(key, val)
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBadger_Read(b *testing.B) {
	const keys = 1000
	db, err := newMemDB("qmaru_read")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(txn *badger.Txn) error {
		for i := range keys {
			if err := txn.Set(fmt.Appendf(nil, "rk_%d", i), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		idx := i % keys
		if err := db.View(func(txn *badger.Txn) error {
			item, err := txn.Get(fmt.Appendf(nil, "rk_%d", idx))
			if err != nil {
				return err
			}
			_, err = item.ValueCopy(nil)
			return err
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBadger_WriteParallel(b *testing.B) {
	db, err := newMemDB("qmaru_write_par")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	var counter atomic.Uint64
	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := counter.Add(1)
			key := []byte("wpar_" + strconv.FormatUint(id, 10))
			val := []byte("v")
			if err := db.Update(func(txn *badger.Txn) error {
				return txn.Set(key, val)
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBadger_ReadParallel(b *testing.B) {
	const keys = 10000
	db, err := newMemDB("qmaru_read_par")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(txn *badger.Txn) error {
		for i := range keys {
			if err := txn.Set(fmt.Appendf(nil, "rpar_%d", i), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := r.Intn(keys)
			if err := db.View(func(txn *badger.Txn) error {
				item, err := txn.Get(fmt.Appendf(nil, "rpar_%d", idx))
				if err != nil {
					return err
				}
				_, err = item.ValueCopy(nil)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBadger_ReadWriteParallel(b *testing.B) {
	const keys = 10000
	db, err := newMemDB("qmaru_rw_par")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(txn *badger.Txn) error {
		for i := range keys {
			if err := txn.Set(fmt.Appendf(nil, "rw_%d", i), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}

	var wcounter atomic.Uint64
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if r.Intn(4) == 0 {
				id := wcounter.Add(1)
				key := []byte("rw_w_" + strconv.FormatUint(id, 10))
				if err := db.Update(func(txn *badger.Txn) error {
					return txn.Set(key, []byte("v"))
				}); err != nil {
					b.Fatal(err)
				}
			} else {
				idx := r.Intn(keys)
				if err := db.View(func(txn *badger.Txn) error {
					item, err := txn.Get(fmt.Appendf(nil, "rw_%d", idx))
					if err != nil {
						return err
					}
					_, err = item.ValueCopy(nil)
					return err
				}); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
