# qdb

Go wrappers for SQL databases, embedded databases, and caches.

## Supported databases

- MySQL — [`mysql`](./mysql)
- PostgreSQL — [`postgresql`](./postgresql)
- SQLite with CGO — [`sqlite`](./sqlite)
- SQLite without CGO — [`sqlitep`](./sqlitep)
- SQLite with Wasm2Go — [`sqlitew`](./sqlitew)
- BadgerDB — [`badger`](./badger)
- BoltDB — [`boltdb`](./boltdb)
- BuntDB — [`buntdb`](./buntdb)
- LevelDB — [`leveldb`](./leveldb)

## Caches

- Redis — [`cache/redis`](./cache/redis)
- LRU and Bloom filter — [`cache/lrubloom`](./cache/lrubloom)

## Example

```go
package main

import "github.com/qmaru/qdb/sqlitew"

func main() {
    db := sqlitew.New(":memory:")
    defer db.Close()

    _, err := db.Exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
    if err != nil {
        panic(err)
    }
}
```
