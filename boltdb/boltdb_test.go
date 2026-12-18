package boltdb_test

import (
	"fmt"
	"github.com/qmaru/qdb/boltdb"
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

func TestBoltDB(t *testing.T) {
	bucketName := "qmaru"
	key := "qmaru"
	keyTx := "qmaru_tx"

	db := boltdb.New("qmaru.db")
	t.Cleanup(func() {
		db.Close()
	})

	bucket := db.Bucket(bucketName)
	if err := bucket.Create(); err != nil {
		t.Fatalf("boltdb create bucket error: %v", err)
	}

	ok, err := bucket.Exists()
	if err != nil {
		t.Fatalf("bucket exists check failed: %v", err)
	}
	if !ok {
		t.Fatalf("bucket %s does not exist", bucketName)
	}

	if err := bucket.Put([]byte(key), []byte("best")); err != nil {
		t.Fatal(err)
	}
	t.Logf("boltdb put key:%s value:%s\n", key, "best")

	val, err := bucket.Get([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("boltdb get key:%s value:%s\n", key, val)

	tx, commit, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	b := tx.Bucket([]byte(bucketName))
	if b == nil {
		t.Fatalf("bucket %s does not exist", bucketName)
	}
	if err := b.Put([]byte(keyTx), []byte("better")); err != nil {
		t.Fatal(err)
	}
	if err := commit(); err != nil {
		t.Fatal(err)
	}
	t.Logf("boltdb transaction set key:%s value:%s\n", keyTx, "better")

	runConcurrentReaders(t, 10, func(t *testing.T) {
		val, err := bucket.Get([]byte(key))
		if err != nil {
			t.Error(err)
			return
		}
		t.Logf("boltdb get key:%s value:%s\n", key, val)

		val2, err := bucket.Get([]byte(keyTx))
		if err != nil {
			t.Error(err)
			return
		}
		t.Logf("boltdb get key:%s value:%s\n", keyTx, val2)

		results, err := bucket.ListKeyValues()
		if err != nil {
			t.Error(err)
			return
		}
		if len(results) != 2 {
			t.Fatalf("unexpected key count: %d", len(results))
		}
		t.Logf("boltdb list keys count:%d\n", len(results))
	})
}
