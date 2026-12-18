package leveldb_test

import (
	"fmt"
	"github.com/qmaru/qdb/leveldb"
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

func TestLevelDB(t *testing.T) {
	key := "qmaru"

	ldb := leveldb.New("qmaru")

	err := ldb.Set([]byte(key), []byte("best"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("leveldb set key:%s value:%s\n", key, "best")

	val, err := ldb.Get([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("leveldb get key:%s value:%s\n", key, val)

	runConcurrentReaders(t, 10, func(t *testing.T) {
		val, err := ldb.Get([]byte(key))
		if err != nil {
			t.Error(err)
			return
		}
		t.Logf("leveldb get key:%s value:%s\n", key, val)
	})
}
