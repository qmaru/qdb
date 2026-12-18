package sqlitew_test

import (
	"fmt"
	"github.com/qmaru/qdb/sqlitew"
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

func TestSqlitew(t *testing.T) {
	sql3w := sqlitew.New(":memory:")
	row, err := sql3w.QueryOne("select sqlite_version()")
	if err != nil {
		t.Fatal(err)
	}
	var result string
	if err := row.Scan(&result); err != nil {
		t.Fatal(err)
	}
	t.Log(result)

	runConcurrentReaders(t, 10, func(t *testing.T) {
		row, err := sql3w.QueryOne("select sqlite_version()")
		if err != nil {
			t.Error(err)
			return
		}
		var v string
		if err := row.Scan(&v); err != nil {
			t.Error(err)
			return
		}
		t.Log(v)
	})
}
