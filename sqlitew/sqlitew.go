package sqlitew

import (
	"database/sql"

	"github.com/qmaru/qdb/internal"

	_ "github.com/ncruces/go-sqlite3/driver"
)

type Tx = *sql.Tx
type Sqlite = internal.SqliteBase

// New creates a new SQLite instance using ncruces/go-sqlite3.
func New(filename string) *Sqlite {
	return &internal.SqliteBase{
		FileName:   filename,
		DriverName: "sqlite3",
	}
}
