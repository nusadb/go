package nusadb_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	nusadb "github.com/nusadb/go"
)

// slowQuery runs far longer than any test waits, unless it is cancelled.
const slowQuery = "SELECT count(*) FROM generate_series(1,3000) a CROSS JOIN generate_series(1,3000) b CROSS JOIN generate_series(1,50) c"

func openDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("nusadb", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// startDB starts a server of its own for a test, set up with the given statements.
func startDB(t *testing.T, setup ...string) (*sql.DB, *testServer) {
	t.Helper()
	ts := startServer(t)
	t.Cleanup(ts.stop)
	db := openDB(t, ts.dsn("nusa-root", ""))
	mustExec(t, db, setup...)
	return db, ts
}

func mustExec(t *testing.T, db *sql.DB, statements ...string) {
	t.Helper()
	for _, s := range statements {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

// queryOne reads one value.
func queryOne[T any](t *testing.T, db interface {
	QueryRow(string, ...any) *sql.Row
}, query string, args ...any) T {
	t.Helper()
	var v T
	if err := db.QueryRow(query, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return v
}

func code(err error) string {
	var e *nusadb.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// within fails the test, instead of blocking it, when fn does not return in time.
func within(t *testing.T, limit time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("still running after %s", limit)
	}
}

// each runs a check with the arguments sent directly and through a prepared statement, which take
// different paths to the server.
func each(t *testing.T, db *sql.DB, query string, args []any, check func(t *testing.T, err error)) {
	t.Helper()
	t.Run("direct", func(t *testing.T) {
		_, err := db.Exec(query, args...)
		check(t, err)
	})
	t.Run("prepared", func(t *testing.T) {
		stmt, err := db.Prepare(query)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Close()
		_, err = stmt.Exec(args...)
		check(t, err)
	})
}

func TestTimeKeepsItsInstant(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (tz TIMESTAMPTZ, ts TIMESTAMP, d DATE, tm TIME, s TEXT)")
	for _, zone := range []*time.Location{time.UTC, time.FixedZone("WIB", 7*3600), time.FixedZone("", -(3*3600 + 1800)), time.FixedZone("LMT", 7*3600+7*60+12)} {
		in := time.Date(2026, 1, 2, 3, 4, 5, 123456000, zone)
		each(t, db, "INSERT INTO t VALUES ($1, $2, $3, $4, $5)", []any{in, in, in, in, in}, func(t *testing.T, err error) {
			if err != nil {
				t.Fatal(err)
			}
			var tz, ts, d time.Time
			var tm, s string
			if err := db.QueryRow("SELECT tz, ts, d, tm, s FROM t").Scan(&tz, &ts, &d, &tm, &s); err != nil {
				t.Fatal(err)
			}
			if !tz.Equal(in) {
				t.Errorf("TIMESTAMPTZ: stored %v, want the instant %v", tz, in)
			}
			// A column without a zone keeps the clock time as it reads.
			if want := time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC); !ts.Equal(want) {
				t.Errorf("TIMESTAMP: stored %v, want %v", ts, want)
			}
			if want := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC); !d.Equal(want) {
				t.Errorf("DATE: stored %v, want %v", d, want)
			}
			if tm != "03:04:05.123456" || s != "2026-01-02 03:04:05.123456" {
				t.Errorf("TIME %q, TEXT %q", tm, s)
			}
			if n := queryOne[int](t, db, "SELECT count(*) FROM t WHERE tz = $1 AND ts = $2 AND d = $3", in, in, in); n != 1 {
				t.Errorf("found %d rows by the same time, want 1", n)
			}
			if n := queryOne[int](t, db, "SELECT count(*) FROM t WHERE tz = $1", in); n != 1 {
				t.Errorf("found %d rows by the same instant, want 1", n)
			}
			mustExec(t, db, "DELETE FROM t")
		})
	}
}

func TestStringsStayText(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT, big BIGINT, s TEXT, v VARCHAR(40))")
	for _, in := range []string{"007", "12.50", "true", "1e5", "", "NULL", "it's", `back\slash`, "628123456789", "99999999999999999999", "héé"} {
		each(t, db, "INSERT INTO t (s, v) VALUES ($1, $2)", []any{in, in}, func(t *testing.T, err error) {
			if err != nil {
				t.Fatalf("%q: %v", in, err)
			}
			var s, v string
			if err := db.QueryRow("SELECT s, v FROM t WHERE s = $1 AND v = $1", in).Scan(&s, &v); err != nil {
				t.Fatalf("%q: %v", in, err)
			}
			if s != in || v != in {
				t.Errorf("stored %q and %q, want %q", s, v, in)
			}
			mustExec(t, db, "DELETE FROM t")
		})
	}
	// Text is still taken by a number column, as a quoted literal is, whatever its size.
	each(t, db, "INSERT INTO t (id, big) VALUES ($1, $2)", []any{"41", "9999999999"}, func(t *testing.T, err error) {
		if err != nil {
			t.Fatal(err)
		}
	})
	if n := queryOne[int](t, db, "SELECT count(*) FROM t WHERE id = $1 AND big = $2", "41", "9999999999"); n != 2 {
		t.Errorf("found %d rows, want 2", n)
	}
}

func TestBytesFollowTheirColumn(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (b BYTEA, s TEXT, j JSON, jb JSONB)")
	raw, text, doc := []byte{0, 255, 'a'}, []byte("hello"), json.RawMessage(`{"a":1}`)
	each(t, db, "INSERT INTO t VALUES ($1, $2, $3, $4)", []any{raw, text, doc, []byte(doc)}, func(t *testing.T, err error) {
		if err != nil {
			t.Fatal(err)
		}
		var b []byte
		var s, j, jb string
		if err := db.QueryRow("SELECT b, s, j, jb FROM t").Scan(&b, &s, &j, &jb); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(b, raw) || s != "hello" || j != `{"a": 1}` || jb != `{"a": 1}` {
			t.Errorf("stored %v, %q, %q, %q", b, s, j, jb)
		}
		mustExec(t, db, "DELETE FROM t")
	})
}

func TestPreparedStatementTakesChangingTypes(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT, s TEXT)")
	stmt, err := db.Prepare("INSERT INTO t VALUES ($1, $2)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for i, args := range [][]any{{1, "a"}, {nil, "b"}, {"3", nil}, {nil, nil}, {4, "007"}} {
		if _, err := stmt.Exec(args...); err != nil {
			t.Fatalf("set %d %v: %v", i, args, err)
		}
	}
	// A failure in between leaves the statement usable.
	if _, err := stmt.Exec("abc", "x"); err == nil {
		t.Fatal("expected an error for text in an INT column")
	}
	if _, err := stmt.Exec(5, "y"); err != nil {
		t.Fatalf("after a failure: %v", err)
	}
	if n := queryOne[int](t, db, "SELECT count(*) FROM t"); n != 6 {
		t.Errorf("stored %d rows, want 6", n)
	}
}

func TestBeginTxOptions(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT)")
	ctx := context.Background()
	for level, want := range map[sql.IsolationLevel]string{
		sql.LevelDefault:        "read committed",
		sql.LevelReadCommitted:  "read committed",
		sql.LevelRepeatableRead: "repeatable read",
		sql.LevelSerializable:   "serializable",
	} {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: level})
		if err != nil {
			t.Fatalf("%s: %v", level, err)
		}
		if got := queryOne[string](t, tx, "SHOW transaction_isolation"); got != want {
			t.Errorf("%s: the server runs at %q", level, got)
		}
		_ = tx.Rollback()
	}
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}); err == nil {
		t.Error("a level the server does not have was accepted")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO t VALUES (1)"); code(err) != "25006" {
		t.Errorf("a write in a read-only transaction: %v", err)
	}
}

func TestCommitOfFailedTransactionIsAnError(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT)")
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("SELECT * FROM missing"); err == nil {
		t.Fatal("expected an error")
	}
	if err := tx.Commit(); code(err) != "25P02" {
		t.Errorf("Commit = %v, want 25P02", err)
	}
	if n := queryOne[int](t, db, "SELECT count(*) FROM t"); n != 0 {
		t.Errorf("%d rows were stored", n)
	}
	// One that went back to a savepoint is not failed any more.
	tx, _ = db.Begin()
	for _, s := range []string{"INSERT INTO t VALUES (1)", "SAVEPOINT a", "SELECT * FROM missing", "ROLLBACK TO SAVEPOINT a"} {
		_, _ = tx.Exec(s)
	}
	if err := tx.Commit(); err != nil {
		t.Errorf("Commit after ROLLBACK TO SAVEPOINT: %v", err)
	}
	if n := queryOne[int](t, db, "SELECT count(*) FROM t"); n != 1 {
		t.Errorf("%d rows were stored, want 1", n)
	}
}

func TestOpenTransactionIsNotPooled(t *testing.T) {
	db, ts := startDB(t, "CREATE TABLE t (id INT)")
	ctx := context.Background()
	pool := openDB(t, ts.dsn("nusa-root", ""))
	pool.SetMaxOpenConns(1)
	conn, err := pool.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"BEGIN", "INSERT INTO t VALUES (1)"} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	_ = conn.Close()
	mustExec(t, pool, "INSERT INTO t VALUES (2)")
	if got := queryOne[int](t, db, "SELECT sum(id) FROM t"); got != 2 {
		t.Errorf("others see the sum %d, want only the row inserted after: 2", got)
	}
}

func TestContextStopsAStatement(t *testing.T) {
	db, _ := startDB(t)
	testContextStops(t, db)
}

func testContextStops(t *testing.T, db *sql.DB) {
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for name, run := range map[string]func(context.Context) error{
		"query": func(ctx context.Context) error { _, err := conn.ExecContext(ctx, slowQuery); return err },
		"args": func(ctx context.Context) error {
			_, err := conn.ExecContext(ctx, slowQuery+" WHERE a.a > $1", 0)
			if code(err) == "42703" {
				_, err = conn.ExecContext(ctx, slowQuery+" WHERE 0 < $1", 1)
			}
			return err
		},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		within(t, 8*time.Second, func() { err = run(ctx) })
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || code(err) != "57014" {
			t.Errorf("%s: %v, want DeadlineExceeded and 57014", name, err)
		}
		// The same connection goes on.
		if _, err := conn.ExecContext(context.Background(), "SELECT 1"); err != nil {
			t.Errorf("%s: the connection after a cancel: %v", name, err)
		}
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := conn.ExecContext(ended, "SELECT 1"); !errors.Is(err, context.Canceled) {
		t.Errorf("an ended context: %v", err)
	}
}

func TestLateCancelSparesTheNextStatement(t *testing.T) {
	db, _ := startDB(t)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for i := 0; i < 300; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(time.Duration(i%15)*30*time.Microsecond, cancel)
		_, _ = conn.ExecContext(ctx, "SELECT 1")
		if _, err := conn.ExecContext(context.Background(), "SELECT count(*) FROM generate_series(1,20000)"); err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		cancel()
	}
}

func TestContextBoundsConnecting(t *testing.T) {
	// A listener that never answers.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for _, option := range []string{"", "?tls=skip-verify"} {
		db := openDB(t, fmt.Sprintf("nusadb://%s/nusadb%s", l.Addr(), option))
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		within(t, 5*time.Second, func() { err = db.PingContext(ctx) })
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%q: %v, want DeadlineExceeded", option, err)
		}
	}
}

func TestSeveralResultSets(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT)")
	rows, err := db.Query("INSERT INTO t VALUES (1); SELECT 1 AS a; SELECT 'x' AS b, 'y' AS c; SELECT id FROM t WHERE false")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for {
		columns, _ := rows.Columns()
		line := strings.Join(columns, ",") + ":"
		for rows.Next() {
			values, dest := make([]string, len(columns)), make([]any, len(columns))
			for i := range values {
				dest[i] = &values[i]
			}
			if err := rows.Scan(dest...); err != nil {
				t.Fatal(err)
			}
			line += strings.Join(values, ",") + ";"
		}
		got = append(got, line)
		if !rows.NextResultSet() {
			break
		}
	}
	if want := "a:1; b,c:x,y; id:"; strings.Join(got, " ") != want {
		t.Errorf("got %q, want %q", strings.Join(got, " "), want)
	}
}

func TestCopyOutsideItsFunctionsIsRefused(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT)")
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	within(t, 10*time.Second, func() {
		for _, s := range []string{"COPY t FROM STDIN", "COPY t TO STDOUT"} {
			if _, err := conn.ExecContext(context.Background(), s); err == nil || !strings.Contains(err.Error(), "needs Copy") {
				t.Errorf("%s: %v", s, err)
			}
		}
		if _, err := nusadb.CopyTo(conn, "COPY t FROM STDIN", &bytes.Buffer{}); err == nil {
			t.Error("CopyTo took a COPY FROM")
		}
		if _, err := conn.ExecContext(context.Background(), "SELECT 1"); err != nil {
			t.Errorf("the connection afterwards: %v", err)
		}
	})
}

func TestPollTimeoutKeepsTheConnection(t *testing.T) {
	db, ts := startDB(t)
	pool := openDB(t, ts.dsn("nusa-root", ""))
	pool.SetMaxOpenConns(1)
	poll := func(timeout time.Duration, listen bool) (note *nusadb.Notification) {
		conn, err := pool.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		err = conn.Raw(func(dc any) error {
			n := dc.(nusadb.Notifier)
			if listen {
				if err := n.Listen("ch"); err != nil {
					return err
				}
			}
			var err error
			note, err = n.Poll(timeout)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return note
	}
	if note := poll(100*time.Millisecond, true); note != nil {
		t.Fatalf("unexpected notification %+v", note)
	}
	// Still the same, listening connection.
	mustExec(t, db, "NOTIFY ch, 'hi'")
	if note := poll(5*time.Second, false); note == nil || note.Payload != "hi" {
		t.Errorf("after a timeout: %+v", note)
	}
}

func TestPreparedStatementsAreFreed(t *testing.T) {
	db, _ := startDB(t)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Raw(func(dc any) error {
		stmt, err := dc.(driver.ConnPrepareContext).PrepareContext(context.Background(), "SELECT 1")
		if err != nil {
			return err
		}
		if _, err := stmt.(driver.StmtExecContext).ExecContext(context.Background(), nil); err != nil {
			return err
		}
		if err := stmt.Close(); err != nil {
			return err
		}
		// The server must not know the statement any more.
		if _, err := stmt.(driver.StmtExecContext).ExecContext(context.Background(), nil); code(err) != "26000" {
			t.Errorf("a closed statement: %v, want 26000", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
func TestRestartedServerIsReconnected(t *testing.T) {
	db, ts := startDB(t)
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	ts.stop()
	again := launchServer(t, ts.port, ts.dir)
	defer again.stop()
	if !again.ready() {
		t.Fatalf("the server did not come back: %s", again.log)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := db.Exec("SELECT 1"); err != nil {
		t.Errorf("first statement after the server came back: %v", err)
	}
}

func TestColumnMetadata(t *testing.T) {
	db, _ := startDB(t, "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(20), n NUMERIC(10,2), a INT[], ip INET)")
	rows, err := db.Query("SELECT id, v, n, a, ip, 1 + 1 AS e FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range types {
		s := c.Name() + " " + c.DatabaseTypeName()
		if nullable, ok := c.Nullable(); ok {
			s += fmt.Sprintf(" null=%t", nullable)
		}
		if n, ok := c.Length(); ok {
			s += fmt.Sprintf(" length=%d", n)
		}
		if p, scale, ok := c.DecimalSize(); ok {
			s += fmt.Sprintf(" size=%d,%d", p, scale)
		}
		got = append(got, s)
	}
	want := "id INT null=false; v TEXT null=true length=20; n NUMERIC null=true size=10,2; a ARRAY null=true; ip INET null=true; e INT"
	if strings.Join(got, "; ") != want {
		t.Errorf("got  %s\nwant %s", strings.Join(got, "; "), want)
	}
}

func TestScramUserNameIsEscaped(t *testing.T) {
	ts := startServer(t, "--auth-user", "a,b=c:secret")
	defer ts.stop()
	if err := openDB(t, ts.dsn("a%2Cb%3Dc", "secret")).Ping(); err != nil {
		t.Error(err)
	}
	if err := openDB(t, ts.dsn("a%2Cb%3Dc", "wrong")).Ping(); err == nil {
		t.Error("a wrong password was accepted")
	}
	if err := openDB(t, ts.dsn("a%2Cb%3Dc", "")).Ping(); err == nil || !strings.Contains(err.Error(), "requires a password") {
		t.Errorf("without a password: %v", err)
	}
}

// TestTLS makes its certificate as it runs: no key is kept in the repository.
func TestTLS(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	for file, block := range map[string]*pem.Block{certFile: {Type: "CERTIFICATE", Bytes: der}, keyFile: {Type: "PRIVATE KEY", Bytes: keyDER}} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ts := startServer(t, "--tls-cert", certFile, "--tls-key", keyFile)
	defer ts.stop()

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	if err := nusadb.RegisterTLSConfig("test-ca", &tls.Config{RootCAs: roots}); err != nil {
		t.Fatal(err)
	}
	defer nusadb.RegisterTLSConfig("test-ca", nil)

	db := openDB(t, ts.dsn("nusa-root", "")+"?tls=test-ca")
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	if err := openDB(t, ts.dsn("nusa-root", "")+"?tls=true").Ping(); err == nil {
		t.Error("a certificate from an unknown authority was accepted")
	}
	// The cancel request has to go through TLS as well.
	testContextStops(t, db)
}
