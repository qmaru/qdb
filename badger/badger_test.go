package badger_test

import (
	"fmt"
	"github.com/qmaru/qdb/badger"
	"testing"
)

func runConcurrentReaders(t *testing.T, readers int, work func(t *testing.T)) {
	t.Helper()
	for i := range readers {
		i := i
		t.Run(fmt.Sprintf("reader-%d", i), func(t *testing.T) {
			t.Parallel()
			work(t)
		})
	}
}

func TestBadgerDB(t *testing.T) {
	db := badger.New("qmaru", nil)
	db.SetMemoryMode(true)

	err := db.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte("qmaru"), []byte("best"))
	})
	if err != nil {
		t.Fatal(err)
	}

	runConcurrentReaders(t, 10, func(t *testing.T) {
		if err := db.View(func(txn *badger.Txn) error {
			item, err := txn.Get([]byte("qmaru"))
			if err != nil {
				return err
			}
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			t.Logf("badger get key:qmaru value:%s\n", val)
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
}
