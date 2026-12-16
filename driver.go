// Package nusadb is a database/sql driver for NusaDB. It speaks the Nusa Wire
// Protocol (docs/wire-protocol.md, PROTOCOL_VERSION 1.1) directly over TCP with
// no cgo and no third-party dependencies.
//
// Register name: "nusadb". DSN (URL form):
//
//	nusadb://user:password@host:port/database
//
// Example:
//
//	db, err := sql.Open("nusadb", "nusadb://nusa-root@127.0.0.1:5678/nusadb")
//	rows, err := db.Query("SELECT id, name FROM t WHERE id = $1", 1)
//
// Placeholders are positional $1, $2, … (the server's native marker).
//
// Transactions: statements autocommit unless wrapped in an explicit transaction.
// db.Begin / db.BeginTx send BEGIN, and the returned Tx commits or rolls back with
// COMMIT/ROLLBACK over the same connection. BeginTx honours the isolation level and
// the read-only option. Commit of a transaction that a failed statement has already
// aborted returns an error, since the server rolls it back.
package nusadb

import (
	"bufio"
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

func init() {
	sql.Register("nusadb", &Driver{})
}

// Preparer is implemented by *sql.DB, *sql.Conn, and *sql.Tx — anything that can prepare a
// statement, so ExecMany can run inside or outside an explicit transaction.
type Preparer interface {
	Prepare(query string) (*sql.Stmt, error)
}

// ExecMany runs query once per argument set, reusing a single prepared statement — the bulk
// insert/update path. It returns the per-set RowsAffected counts. The Nusa wire protocol has no
// batch pipeline, so this performs N round-trips, not one; the first failing set returns the counts
// gathered so far together with its error. database/sql has no batch interface, so this is the
// idiomatic NusaDB helper for bulk DML.
func ExecMany(p Preparer, query string, argsList [][]any) ([]int64, error) {
	stmt, err := p.Prepare(query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stmt.Close() }()
	counts := make([]int64, 0, len(argsList))
	for _, args := range argsList {
		res, err := stmt.Exec(args...)
		if err != nil {
			return counts, err
		}
		n, _ := res.RowsAffected()
		counts = append(counts, n)
	}
	return counts, nil
}

// CopyIn bulk-loads via COPY ... FROM STDIN over a checked-out *sql.Conn (get one with
// db.Conn(ctx)). src yields the server's text format (tab-delimited fields, \N for SQL NULL, one row
// per line); you write the COPY statement with any WITH (...) options. Returns the rows loaded.
// database/sql has no COPY interface, so this reaches the driver connection via (*sql.Conn).Raw.
func CopyIn(sc *sql.Conn, query string, src io.Reader) (int64, error) {
	var n int64
	err := sc.Raw(func(dc any) error {
		cc, ok := dc.(*conn)
		if !ok {
			return errors.New("nusadb: not a nusadb connection")
		}
		var e error
		n, e = cc.copyIn(query, src)
		return e
	})
	return n, err
}

// CopyTo bulk-exports via COPY ... TO STDOUT over a checked-out *sql.Conn, writing the server's
// text-format rows to dst. Returns the rows exported.
func CopyTo(sc *sql.Conn, query string, dst io.Writer) (int64, error) {
	var n int64
	err := sc.Raw(func(dc any) error {
		cc, ok := dc.(*conn)
		if !ok {
			return errors.New("nusadb: not a nusadb connection")
		}
		var e error
		n, e = cc.copyOut(query, dst)
		return e
	})
	return n, err
}

// Error is a structured server error: a 5-character SQLSTATE plus a message
// (docs/wire-protocol.md §14).
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("nusadb: %s: %s", e.Code, e.Message) }

// Config is a parsed DSN.
type Config struct {
	Host     string
	Port     int
	User     string
	Database string
	Password string
	// TLSConfig, when non-nil, wraps the connection in TLS (implicit TLS — the server expects the
	// handshake before any frame). Set it via the DSN `tls` parameter (see ParseDSN).
	TLSConfig *tls.Config
}

var (
	tlsConfigsMu sync.RWMutex
	tlsConfigs   = map[string]*tls.Config{}
)

// RegisterTLSConfig registers a *tls.Config under name so a DSN can select it with `tls=<name>` —
// the way to supply a custom CA, a client certificate (mTLS), or a server name. Passing a nil cfg
// removes the entry. The names "true", "false", and "skip-verify" are reserved.
func RegisterTLSConfig(name string, cfg *tls.Config) error {
	switch name {
	case "", "true", "false", "skip-verify":
		return fmt.Errorf("nusadb: reserved TLS config name %q", name)
	}
	tlsConfigsMu.Lock()
	defer tlsConfigsMu.Unlock()
	if cfg == nil {
		delete(tlsConfigs, name)
	} else {
		tlsConfigs[name] = cfg
	}
	return nil
}

func lookupTLSConfig(name string) (*tls.Config, bool) {
	tlsConfigsMu.RLock()
	defer tlsConfigsMu.RUnlock()
	cfg, ok := tlsConfigs[name]
	return cfg, ok
}

// What a DSN that names no user connects as.
const (
	defaultUser     = "nusa-root"
	defaultPassword = "nusa-root"
)

// ParseDSN parses a "nusadb://user:password@host:port/database" URL.
func ParseDSN(dsn string) (*Config, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("nusadb: invalid DSN: %w", err)
	}
	if u.Scheme != "nusadb" {
		return nil, fmt.Errorf("nusadb: DSN scheme must be nusadb://, got %q", u.Scheme)
	}
	cfg := &Config{Host: "127.0.0.1", Port: 5678, User: defaultUser, Database: "nusadb"}
	if h := u.Hostname(); h != "" {
		cfg.Host = h
	}
	if p := u.Port(); p != "" {
		port, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("nusadb: invalid port %q", p)
		}
		cfg.Port = port
	}
	if name := u.User.Username(); name != "" {
		cfg.User = name
	}
	if pw, ok := u.User.Password(); ok {
		cfg.Password = pw
	} else if cfg.User == defaultUser {
		// Only the default user has a default password: for anyone else, a missing password is
		// reported as missing instead of failing as a wrong one.
		cfg.Password = defaultPassword
	}
	if db := u.Path; len(db) > 1 {
		cfg.Database = db[1:]
	}
	// `tls` selects how the connection is secured: "true" verifies the server against the system
	// roots and the host name; "skip-verify" encrypts without verification (development only); any
	// other value names a config registered with RegisterTLSConfig; "false"/absent stays plaintext.
	switch tlsParam := u.Query().Get("tls"); tlsParam {
	case "", "false":
		// plaintext
	case "true":
		cfg.TLSConfig = &tls.Config{ServerName: cfg.Host, MinVersion: tls.VersionTLS13}
	case "skip-verify":
		cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13} //nolint:gosec // explicit opt-in
	default:
		registered, ok := lookupTLSConfig(tlsParam)
		if !ok {
			return nil, fmt.Errorf("nusadb: unknown tls config %q (register it with RegisterTLSConfig)", tlsParam)
		}
		clone := registered.Clone()
		if clone.ServerName == "" {
			clone.ServerName = cfg.Host
		}
		cfg.TLSConfig = clone
	}
	return cfg, nil
}

// Driver implements driver.Driver and driver.DriverContext.
type Driver struct{}

// Open opens a new connection from a DSN.
func (d *Driver) Open(dsn string) (driver.Conn, error) {
	connector, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return connector.Connect(context.Background())
}

// OpenConnector returns a connector for the DSN (driver.DriverContext).
func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return &connector{cfg: cfg, driver: d}, nil
}

type connector struct {
	cfg    *Config
	driver *Driver
}

func (c *connector) Driver() driver.Driver { return c.driver }

// Connect opens and authenticates a connection. The whole exchange (dial, TLS, authentication)
// honours ctx, so a server that accepts the connection and never answers does not block past it.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	netConn, err := c.cfg.dial(ctx)
	if err != nil {
		return nil, err
	}
	co := &conn{cfg: c.cfg, netConn: netConn, r: bufio.NewReader(netConn), txStatus: txIdle, lastUsed: time.Now()}
	stop := context.AfterFunc(ctx, func() { _ = netConn.SetDeadline(time.Unix(1, 0)) })
	err = co.handshake()
	if !stop() && err == nil {
		// ctx ended while the handshake was completing: the past deadline is on the socket, or
		// about to be, so the connection cannot be used.
		err = ctx.Err()
	}
	if err != nil {
		_ = netConn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, &contextError{ctx: ctxErr, cause: err}
		}
		return nil, err
	}
	return co, nil
}

// dial opens the transport: TCP, then TLS when the DSN asks for it.
func (cfg *Config) dial(ctx context.Context) (net.Conn, error) {
	var d net.Dialer
	netConn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)))
	if err != nil {
		return nil, err
	}
	// Disable Nagle's algorithm: the wire protocol is request/response, so coalescing
	// small frames trades ~40ms of delayed-ACK latency per round-trip for nothing.
	if tcp, ok := netConn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	// Implicit TLS: a server started with --tls-cert/--tls-key expects the TLS handshake before any
	// protocol frame, so wrap the socket and complete the handshake up front (NoDelay is already set
	// on the underlying TCP socket above).
	if cfg.TLSConfig != nil {
		tlsConn := tls.Client(netConn, cfg.TLSConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = netConn.Close()
			return nil, fmt.Errorf("nusadb: TLS handshake failed: %w", err)
		}
		return tlsConn, nil
	}
	return netConn, nil
}

// conn is one authenticated connection.
type conn struct {
	cfg      *Config
	netConn  net.Conn
	r        *bufio.Reader
	pid      uint32
	secret   uint32
	hasKey   bool
	nextName uint64
	badConn  bool
	// txStatus is the transaction status of the last ReadyForQuery (docs/wire-protocol.md §8.1).
	txStatus byte
	// lastUsed is when the connection last heard from the server: one idle for a while is checked
	// before it is used again.
	lastUsed time.Time
	// Async LISTEN/NOTIFY messages received while reading other responses; drained by Notifications.
	notifications []Notification
}

// Notifier is the asynchronous LISTEN/NOTIFY API of a NusaDB connection. Reach it through the
// standard library with sql.Conn.Raw:
//
//	sqlConn.Raw(func(dc any) error {
//	    nc := dc.(nusadb.Notifier)
//	    _ = nc.Listen("orders")
//	    n, _ := nc.Poll(5 * time.Second)
//	    ...
//	    return nil
//	})
type Notifier interface {
	// Listen subscribes to notifications on a channel (LISTEN channel).
	Listen(channel string) error
	// Unlisten stops listening on a channel (UNLISTEN channel); "" unlistens all (UNLISTEN *).
	Unlisten(channel string) error
	// Notify sends a notification with an optional payload (NOTIFY channel[, 'payload']).
	Notify(channel, payload string) error
	// Notifications returns and clears notifications already received (no socket read).
	Notifications() []Notification
	// Poll waits up to timeout for the next notification (nil on timeout; 0 blocks).
	Poll(timeout time.Duration) (*Notification, error)
}

// Notification is an asynchronous LISTEN/NOTIFY message delivered by the server.
type Notification struct {
	// PID is the backend pid of the connection that issued the NOTIFY.
	PID uint32
	// Channel is the channel the notification was sent on.
	Channel string
	// Payload is the payload (empty string when NOTIFY carried none).
	Payload string
}

func (c *conn) handshake() error {
	if err := c.send(encStartup(c.cfg.User, c.cfg.Database)); err != nil {
		return err
	}
	for {
		msg, err := c.read()
		if err != nil {
			return err
		}
		switch msg.typ {
		case bAuth:
			rd := msg.reader()
			sub, err := rd.u32()
			if err != nil {
				return err
			}
			if sub == authSASL {
				if err := c.scram(rd); err != nil {
					return err
				}
			}
		case bBackendKey:
			rd := msg.reader()
			pid, err := rd.u32()
			if err != nil {
				return err
			}
			secret, err := rd.u32()
			if err != nil {
				return err
			}
			c.pid, c.secret, c.hasKey = pid, secret, true
		case bReady:
			return nil
		case bError:
			return readError(msg)
		}
	}
}

func (c *conn) scram(offer *reader) error {
	count, err := offer.u16()
	if err != nil {
		return err
	}
	supported := false
	for i := uint16(0); i < count; i++ {
		m, err := offer.str()
		if err != nil {
			return err
		}
		if m == scramMechanism {
			supported = true
		}
	}
	if !supported {
		return errors.New("nusadb: server offered no supported SASL mechanism")
	}
	if c.cfg.Password == "" {
		return errors.New("nusadb: server requires a password but none was given")
	}

	nonce, bare, first, err := scramClientFirst(c.cfg.User)
	if err != nil {
		return err
	}
	if err := c.send(encSaslInitial(scramMechanism, []byte(first))); err != nil {
		return err
	}

	msg, err := c.read()
	if err != nil {
		return err
	}
	if msg.typ == bError {
		return readError(msg)
	}
	rd := msg.reader()
	if msg.typ != bAuth {
		return errors.New("nusadb: expected a SASL continue message")
	}
	if sub, err := rd.u32(); err != nil || sub != authSASLContinue {
		return errors.New("nusadb: expected a SASL continue message")
	}
	serverFirst := string(rd.rest())

	final, expected, err := scramClientFinal(c.cfg.Password, nonce, bare, serverFirst)
	if err != nil {
		return err
	}
	if err := c.send(encSaslResponse(final)); err != nil {
		return err
	}

	msg, err = c.read()
	if err != nil {
		return err
	}
	if msg.typ == bError {
		return readError(msg)
	}
	rd = msg.reader()
	if msg.typ != bAuth {
		return errors.New("nusadb: expected a SASL final message")
	}
	if sub, err := rd.u32(); err != nil || sub != authSASLFinal {
		return errors.New("nusadb: expected a SASL final message")
	}
	if !verifyServerFinal(string(rd.rest()), expected) {
		return errors.New("nusadb: server signature did not verify")
	}
	return nil
}

// quoteIdentifier quotes an identifier (a LISTEN/NOTIFY channel) so an arbitrary name is emitted
// safely; the server folds a quoted identifier to its literal value.
func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// quoteLiteral quotes a string as a SQL literal ('…', doubling '), for a NOTIFY payload.
func quoteLiteral(text string) string {
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}

// decodeNotification decodes a NotificationResponse body: [pid:u32][channel:str][payload:str].
func decodeNotification(msg message) (Notification, error) {
	rd := msg.reader()
	pid, err := rd.u32()
	if err != nil {
		return Notification{}, err
	}
	channel, err := rd.str()
	if err != nil {
		return Notification{}, err
	}
	payload, err := rd.str()
	if err != nil {
		return Notification{}, err
	}
	return Notification{PID: pid, Channel: channel, Payload: payload}, nil
}

// Listen subscribes to asynchronous notifications on channel (LISTEN channel). Collect them with
// Notifications or Poll.
func (c *conn) Listen(channel string) error {
	_, err := c.simpleQuery("LISTEN " + quoteIdentifier(channel))
	return err
}

// Unlisten stops listening on channel (UNLISTEN channel); an empty channel unlistens all (UNLISTEN *).
func (c *conn) Unlisten(channel string) error {
	target := "*"
	if channel != "" {
		target = quoteIdentifier(channel)
	}
	_, err := c.simpleQuery("UNLISTEN " + target)
	return err
}

// Notify sends a notification on channel with an optional payload (NOTIFY channel[, 'payload']).
func (c *conn) Notify(channel, payload string) error {
	sql := "NOTIFY " + quoteIdentifier(channel)
	if payload != "" {
		sql += ", " + quoteLiteral(payload)
	}
	_, err := c.simpleQuery(sql)
	return err
}

// Notifications returns and clears the notifications already received (buffered while reading other
// responses). It does not touch the socket — use Poll to wait for new ones.
func (c *conn) Notifications() []Notification {
	pending := c.notifications
	c.notifications = nil
	return pending
}

// Poll waits up to timeout for the next notification (a buffered one is returned immediately; nil on
// timeout). A timeout of 0 blocks until one arrives. Only meaningful after Listen. A timeout leaves
// the connection usable.
func (c *conn) Poll(timeout time.Duration) (*Notification, error) {
	if len(c.notifications) > 0 {
		note := c.notifications[0]
		c.notifications = c.notifications[1:]
		return &note, nil
	}
	if c.badConn {
		return nil, driver.ErrBadConn
	}
	deadline := time.Now().Add(timeout)
	for {
		if timeout > 0 {
			// The deadline covers only the wait for a message to start. Peek consumes nothing, so
			// running out of time never leaves a message half read.
			if err := c.netConn.SetReadDeadline(deadline); err != nil {
				return nil, c.fail(err)
			}
			_, err := c.r.Peek(1)
			if resetErr := c.netConn.SetReadDeadline(time.Time{}); resetErr != nil {
				return nil, c.fail(resetErr)
			}
			if isTimeout(err) {
				return nil, nil
			}
			if err != nil {
				return nil, c.fail(err)
			}
		}
		msg, err := c.read()
		if err != nil {
			return nil, err
		}
		switch msg.typ {
		case bNotification:
			note, derr := decodeNotification(msg)
			if derr != nil {
				return nil, c.fail(derr)
			}
			return &note, nil
		case bNotice:
			// Not a notification: keep waiting.
		case bError:
			// Nothing was asked of the server, so this is it ending the session.
			return nil, c.fail(readError(msg))
		default:
			return nil, c.fail(fmt.Errorf("nusadb: unexpected message %q while polling for notifications", msg.typ))
		}
	}
}

// copyIn drives COPY ... FROM STDIN (§12.1): stream src as CopyData chunks, finish with CopyDone,
// and return the loaded row count. A read error on src sends CopyFail and leaves the conn ready.
func (c *conn) copyIn(query string, src io.Reader) (int64, error) {
	if err := c.send(encQuery(query)); err != nil {
		return 0, err
	}
	if err := c.awaitCopyStart(bCopyIn); err != nil {
		return 0, err
	}
	buf := make([]byte, 64*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if serr := c.send(encCopyData(buf[:n])); serr != nil {
				return 0, serr
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = c.send(encCopyFail("nusadb: client read error during COPY"))
			c.drainToReady()
			return 0, fmt.Errorf("nusadb: COPY source read failed: %w", err)
		}
	}
	if err := c.send(encCopyDone()); err != nil {
		return 0, err
	}
	return c.finishCopy()
}

// copyOut drives COPY ... TO STDOUT (§12.2): write each CopyData chunk to dst, return the row count.
func (c *conn) copyOut(query string, dst io.Writer) (int64, error) {
	if err := c.send(encQuery(query)); err != nil {
		return 0, err
	}
	if err := c.awaitCopyStart(bCopyOut); err != nil {
		return 0, err
	}
	for {
		msg, err := c.read()
		if err != nil {
			return 0, err
		}
		switch msg.typ {
		case bCopyData:
			if _, werr := dst.Write(msg.payload); werr != nil {
				c.drainToReady()
				return 0, fmt.Errorf("nusadb: COPY sink write failed: %w", werr)
			}
		case bCopyDone:
			return c.finishCopy()
		case bError:
			serverErr := readError(msg)
			c.drainToReady()
			return 0, serverErr
		}
	}
}

// awaitCopyStart reads until the expected CopyInResponse/CopyOutResponse; a refused COPY arrives as
// Error then ReadyForQuery and is surfaced, the conn left ready.
func (c *conn) awaitCopyStart(expected byte) error {
	var serverErr error
	for {
		msg, err := c.read()
		if err != nil {
			return err
		}
		switch msg.typ {
		case expected:
			return nil
		case bCopyIn:
			// A COPY ... FROM STDIN given to CopyTo: refuse it, or both sides wait for data.
			if err := c.send(encCopyFail("the statement was not run through CopyIn")); err != nil {
				return err
			}
		case bError:
			serverErr = readError(msg)
		case bReady:
			if serverErr != nil {
				return serverErr
			}
			return errors.New("nusadb: COPY did not start")
		}
	}
}

// finishCopy drains to ReadyForQuery, returning the row count from the COPY <n> command tag.
func (c *conn) finishCopy() (int64, error) {
	var tag string
	var serverErr error
	for {
		msg, err := c.read()
		if err != nil {
			return 0, err
		}
		switch msg.typ {
		case bCommandComplete:
			if tag, err = msg.reader().str(); err != nil {
				return 0, err
			}
		case bError:
			serverErr = readError(msg)
		case bReady:
			if serverErr != nil {
				return 0, serverErr
			}
			return copyCount(tag), nil
		}
	}
}

// drainToReady reads and discards frames until ReadyForQuery (best-effort resync).
func (c *conn) drainToReady() {
	for {
		msg, err := c.read()
		if err != nil || msg.typ == bReady {
			return
		}
	}
}

// copyCount parses the row count from a "COPY <n>" command tag (0 if absent/unparseable).
func copyCount(tag string) int64 {
	for i := len(tag) - 1; i >= 0; i-- {
		if tag[i] == ' ' {
			n, err := strconv.ParseInt(tag[i+1:], 10, 64)
			if err != nil {
				return 0
			}
			return n
		}
	}
	return 0
}

// timeLayouts are tried in order for DATE / TIMESTAMP columns; the `.999999999` makes the fractional
// seconds optional, and `-07` / `-07:00` cover the server's bare and colon-separated offsets.
var timeLayouts = []string{
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999-07",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

// decodeCell turns a text-format field into a typed database/sql driver.Value by its protocol 1.1
// type tag: BOOL->bool, INT->int64, FLOAT->float64, DATE/TIMESTAMP->time.Time, BYTES->[]byte. Other
// types (NUMERIC, UUID, TIME, INTERVAL, JSON, ARRAY, TEXT) have no distinct driver.Value and stay a
// string. A value that does not parse as its tag falls back to the raw string, so an unexpected wire
// form never fails the scan.
func decodeCell(field []byte, typeName string) driver.Value {
	switch typeName {
	case "BYTES":
		// A BYTEA column arrives as \x<hex>; decode it to the raw bytes.
		return decodeByteaHex(field)
	case "BOOL":
		s := string(field)
		return s == "true" || s == "t" || s == "1"
	case "INT":
		if n, err := strconv.ParseInt(string(field), 10, 64); err == nil {
			return n
		}
		return string(field)
	case "FLOAT":
		if f, err := strconv.ParseFloat(string(field), 64); err == nil {
			return f
		}
		return string(field)
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ":
		for _, layout := range timeLayouts {
			if t, err := time.Parse(layout, string(field)); err == nil {
				return t
			}
		}
		return string(field)
	default:
		return string(field)
	}
}

// result implements driver.Result.
type result struct {
	affected int64
}

// LastInsertId reports 0: the server tells a generated key only through RETURNING. Returning 0
// (rather than an error) lets ORMs that probe it keep an explicit key.
func (r result) LastInsertId() (int64, error) {
	return 0, nil
}

func (r result) RowsAffected() (int64, error) { return r.affected, nil }

// --- helpers ---

func readError(msg message) error {
	rd := msg.reader()
	code, err := rd.str()
	if err != nil {
		return err
	}
	message, err := rd.str()
	if err != nil {
		return err
	}
	return &Error{Code: code, Message: message}
}

// byteaHexLiteral renders bytes as the BYTEA text form \x<hex>.
func byteaHexLiteral(b []byte) []byte {
	out := make([]byte, 2+hex.EncodedLen(len(b)))
	out[0] = '\\'
	out[1] = 'x'
	hex.Encode(out[2:], b)
	return out
}

// decodeByteaHex decodes a BYTEA \x<hex> text field to raw bytes (falls back to the raw field on a
// malformed value).
func decodeByteaHex(field []byte) []byte {
	h := field
	if len(h) >= 2 && h[0] == '\\' && h[1] == 'x' {
		h = h[2:]
	}
	out := make([]byte, hex.DecodedLen(len(h)))
	if _, err := hex.Decode(out, h); err != nil {
		return append([]byte(nil), field...)
	}
	return out
}

func parseAffected(tag string) int64 {
	if tag == "" {
		return 0
	}
	last := tag
	for i := len(tag) - 1; i >= 0; i-- {
		if tag[i] == ' ' {
			last = tag[i+1:]
			break
		}
	}
	n, err := strconv.ParseInt(last, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// Ensure interface conformance at compile time.
var (
	_ driver.Driver             = (*Driver)(nil)
	_ driver.DriverContext      = (*Driver)(nil)
	_ driver.Connector          = (*connector)(nil)
	_ driver.Conn               = (*conn)(nil)
	_ driver.ConnPrepareContext = (*conn)(nil)
	_ driver.QueryerContext     = (*conn)(nil)
	_ driver.ExecerContext      = (*conn)(nil)
	_ driver.Pinger             = (*conn)(nil)
	_ driver.Validator          = (*conn)(nil)
	_ driver.Tx                 = (*nusaTx)(nil)
	_ driver.Stmt               = (*stmt)(nil)
	_ driver.StmtQueryContext   = (*stmt)(nil)
	_ driver.StmtExecContext    = (*stmt)(nil)
	_ driver.Rows               = (*rows)(nil)
	_ driver.Result             = (result{})
)
