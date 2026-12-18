package postgresql_test

import (
	"fmt"
	"github.com/qmaru/qdb/postgresql"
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

func TestPostgresql(t *testing.T) {
	psql := postgresql.NewDefault("127.0.0.1", 5432, "qmaru", "123456", "qmaru")
	err := psql.Ping()
	if err != nil {
		t.Fatal(err)
	}

	runConcurrentReaders(t, 10, func(t *testing.T) {
		row, err := psql.QueryOne("SELECT version()")
		if err != nil {
			t.Error(err)
			return
		}
		var version string
		if err := row.Scan(&version); err != nil {
			t.Error(err)
			return
		}
		t.Logf("normal query: %s\n", version)
	})

	runConcurrentReaders(t, 5, func(t *testing.T) {
		err := psql.Transaction(func(tx postgresql.Tx) error {
			row, err := psql.QueryOneWithTx(tx, "SELECT version()")
			if err != nil {
				return err
			}
			var version string
			return row.Scan(&version)
		})
		if err != nil {
			t.Error(err)
			return
		}
		t.Log("transaction query ok")
	})
}
