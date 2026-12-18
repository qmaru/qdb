package buntdb_test

import (
	"fmt"
	"github.com/qmaru/qdb/buntdb"
	"testing"
	"time"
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

func TestBuntDB(t *testing.T) {
	db := buntdb.NewMemory()

	err := db.Update(func(tx *buntdb.Tx) error {
		_, _, err := tx.Set("qmaru", "best", &buntdb.SetOptions{
			Expires: true,
			TTL:     time.Duration(30 * time.Second),
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("buntdb set key:%s value:%s\n", "qmaru", "best")

	runConcurrentReaders(t, 10, func(t *testing.T) {
		err := db.View(func(tx *buntdb.Tx) error {
			val, err := tx.Get("qmaru")
			if err != nil {
				return err
			}
			t.Logf("buntdb get key:%s value:%s\n", "qmaru", val)
			return nil
		})
		if err != nil {
			t.Error(err)
		}
	})
}
