# nusadb-go — Go `database/sql` driver for NusaDB

A pure-Go, dependency-free driver that speaks the
[Nusa Wire Protocol](https://github.com/nusadb/nusadb/blob/master/docs/wire-protocol.md)
(`PROTOCOL_VERSION 1.4`) directly over TCP. No cgo, no third-party modules (SCRAM-SHA-256
uses the Go 1.24 stdlib `crypto/pbkdf2`). `sql.ColumnType` reports each column's NusaDB type
name, whether it takes NULL, the length of a `VARCHAR(n)` and the precision of a `NUMERIC(p, s)`.

For GORM, see the dialector in [`gorm/`](gorm/).

## Install

```bash
go get github.com/nusadb/go
```

Requires Go 1.24+.

## Usage

```go
import (
	"database/sql"
	_ "github.com/nusadb/go" // registers the "nusadb" driver
)

db, err := sql.Open("nusadb", "nusadb://nusa-root@127.0.0.1:5678/nusadb")
if err != nil {
	log.Fatal(err)
}
defer db.Close()

_, err = db.Exec("CREATE TABLE t (id INT NOT NULL, name TEXT)")
_, err = db.Exec("INSERT INTO t VALUES ($1, $2)", 1, "alice")

var name string
err = db.QueryRow("SELECT name FROM t WHERE id = $1", 1).Scan(&name)
```

### Value types

Each cell decodes to a typed `database/sql/driver.Value` by the column's type
tag: `BOOL` → `bool`, `INT` → `int64`, `FLOAT` → `float64`, `DATE`/`TIMESTAMP`/`TIMESTAMPTZ` →
`time.Time`, `BYTEA` → `[]byte`. `NUMERIC`, `UUID`, `TIME`, `INTERVAL`, `JSON`, `ARRAY`, and
`TEXT` have no distinct `driver.Value` and come back as `string`. `Scan` still converts to your
destination type either way; the typing matters when scanning into `interface{}`. A value that
does not parse as its tag falls back to the raw string, so an unexpected wire form never fails
the scan.

### DSN

```
nusadb://user:password@host:port/database
```

Defaults: host `127.0.0.1`, port `5678`, user and password `nusa-root`, database `nusadb`. A DSN that
names another user without a password connects without one. Creating schemas and databases takes a
superuser, such as `nusadb-root`.

### Parameters

Placeholders are positional **`$1`, `$2`, …**. Pass the values to `Exec`/`Query`;
`nil` is SQL `NULL`. Each value is sent with its type, so the string `"007"` stays text.

- `time.Time` follows the parameter's type. A `TIMESTAMPTZ` gets the instant. `TIMESTAMP`, `DATE` and
  `TIME` have no zone and get the date and clock time the value shows in its own location.
- `[]byte` is binary for a `BYTEA` parameter, and text for any other type, so a `json.RawMessage`
  goes into a `JSON` column as it is.

To know the parameter's type, a statement run with a `time.Time` or a `[]byte` takes one more round
trip. Prepare it to pay that once.

The server does not bind a placeholder in `LIMIT` and `OFFSET`, in the `DO UPDATE` of an
`ON CONFLICT`, or in `INSERT ... SELECT`.

### Several statements

A query without arguments may hold several statements, separated by `;`. `rows.NextResultSet()` moves
to the result of the next one that returns rows.

### Authentication

When the server runs with `--auth-user USER:PASSWORD`, put the password in the DSN
userinfo. The driver performs SCRAM-SHA-256 and verifies the server's signature
(mutual auth, constant-time).

### Batch (bulk insert/update)

`database/sql` has no batch interface, so the package provides `nusadb.ExecMany(db, sql, argsList)`:
it runs `sql` once per argument set, reusing a single prepared statement, and returns the per-set
`RowsAffected` counts. The wire protocol has no batch pipeline, so this is N round-trips, not one.

```go
counts, err := nusadb.ExecMany(db, "INSERT INTO t VALUES ($1, $2)", [][]any{
	{1, "a"}, {2, "b"}, {3, "c"},
})
```

### Bulk load / export (`COPY`)

For high-throughput load/export, `CopyIn` / `CopyTo` drive the `COPY` sub-protocol — one round-trip
for the whole dataset. `database/sql` has no COPY interface, so they take a checked-out `*sql.Conn`
(`db.Conn(ctx)`). Move bytes in the server's text format (tab-delimited fields, `\N` for SQL `NULL`,
one row per line); you write the `COPY` statement with any `WITH (...)` options.

```go
sc, _ := db.Conn(ctx)
defer sc.Close()

loaded, err := nusadb.CopyIn(sc, "COPY t (id, name) FROM STDIN",
	strings.NewReader("1\talice\n2\t\\N\n"))

var buf bytes.Buffer
exported, err := nusadb.CopyTo(sc, "COPY t TO STDOUT", &buf)
```

A `COPY` the server refuses (bad SQL, an RLS-protected table) returns an error; the connection stays usable.
So does `COPY ... FROM STDIN` or `TO STDOUT` run through `Exec` or `Query`.

### Context cancellation

The context bounds connecting, preparing and running a statement. If it ends while a statement
runs, the driver opens a side connection (over TLS when the first one is) and sends a
`CancelRequest`, so the server aborts the statement and the connection stays usable. The error
matches `context.Canceled` or `context.DeadlineExceeded` with `errors.Is`, and the server's
`*nusadb.Error` with `errors.As`. A server that does not answer within 10 seconds loses the connection.

### Connection pool

A connection that sat idle is checked before it is used again, so a server restart does not fail the
next statement. A connection left inside a transaction opened with a plain `BEGIN` is closed rather
than pooled.

## Transactions

Statements autocommit unless wrapped in an explicit transaction. `db.Begin()` (and
`db.BeginTx`) send `BEGIN`, and the returned `*sql.Tx` commits or rolls back with
`COMMIT`/`ROLLBACK`. `BeginTx` takes the isolation levels read uncommitted, read committed, repeatable
read and serializable, and the read-only option; another level is an error.

After a statement fails, the server rolls the transaction back even when asked to commit. `Commit`
then returns a `*nusadb.Error` with code `25P02`. The server does not wait for a row another
transaction changed: it answers `40001`, and the transaction has to be run again.

`LastInsertId` is unsupported; use `RETURNING`.

```go
tx, _ := db.Begin()
tx.Exec("INSERT INTO t VALUES (1)")
tx.Commit() // or tx.Rollback()
```

Savepoints work through the same `*sql.Tx` — `database/sql` has no dedicated savepoint API, so
issue them as statements:

```go
tx, _ := db.Begin()
tx.Exec("INSERT INTO t VALUES (1)")
tx.Exec("SAVEPOINT sp1")
tx.Exec("INSERT INTO t VALUES (2)")
tx.Exec("ROLLBACK TO SAVEPOINT sp1") // undoes (2), keeps (1); the transaction continues
tx.Commit()
```

## Notifications (LISTEN/NOTIFY)

`database/sql` has no notification API, so reach it through `sql.Conn.Raw` and the `Notifier`
interface. `Listen(channel)` subscribes; a `Notify(channel, payload)` from any connection on the same
database is delivered asynchronously. `Poll(timeout)` waits for the next one (0 blocks), or
`Notifications()` drains those buffered during other queries:

```go
conn, _ := db.Conn(ctx)
conn.Raw(func(dc any) error {
    nc := dc.(nusadb.Notifier)
    _ = nc.Listen("orders")
    note, _ := nc.Poll(5 * time.Second) // -> *Notification{PID, Channel, Payload}, or nil on timeout
    fmt.Println(note.Channel, note.Payload)
    return nc.Unlisten("orders")
})
```

## TLS

The server uses **implicit TLS 1.3** (start it with `--tls-cert`/`--tls-key`). Enable it from the
DSN with the `tls` parameter:

```
nusadb://user@host:5678/nusadb?tls=true          # verify against the system roots + host name
nusadb://user@host:5678/nusadb?tls=skip-verify   # encrypt without verification (development only)
nusadb://user@host:5678/nusadb?tls=mycfg         # use a config registered with RegisterTLSConfig
```

For a custom CA, a client certificate (mTLS), or a pinned server name, register a `*tls.Config`
before opening the connection and reference it by name:

```go
nusadb.RegisterTLSConfig("mycfg", &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}})
db, _ := sql.Open("nusadb", "nusadb://user@host:5678/nusadb?tls=mycfg")
```

`tls` is absent (plaintext) by default.

## Test

```bash
NUSADB_SERVER_BIN=/path/to/nusadb-server go test ./...
```

The tests start the server themselves. They are skipped when `NUSADB_SERVER_BIN` is not set and no
server is found in a cargo build directory.

## License

Apache-2.0.
