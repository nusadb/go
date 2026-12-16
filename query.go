package nusadb

// Running statements: the request/response cycle, context cancellation, results, and the
// database/sql interfaces built on them.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"time"
)

// Transaction status bytes of ReadyForQuery (docs/wire-protocol.md §8.1).
const (
	txIdle   = 'I'
	txFailed = 'E'
)

const (
	// cancelDialTimeout bounds the side connection that carries a CancelRequest.
	cancelDialTimeout = 5 * time.Second
	// cancelGrace is how long a statement may take to stop once its context has ended. A server
	// that has not answered by then is given up on, and the connection closed.
	cancelGrace = 10 * time.Second
	// cancelRetry is the pause before asking again: the server drops a cancel that arrives just
	// before it starts the statement.
	cancelRetry = 200 * time.Millisecond
	// idleCheckAfter is how long a pooled connection may sit unused before it is checked for a
	// server that went away, and idleCheckWait how long that check waits for a sign of it.
	idleCheckAfter = 100 * time.Millisecond
	idleCheckWait  = 500 * time.Microsecond
)

// SQLSTATEs the driver acts on or reports itself.
const (
	codeQueryCanceled = "57014"
	codeFailedTx      = "25P02"
)

// contextError is an operation that stopped because its context ended. errors.Is finds the context's
// own error, and errors.As the server's, when the server is what reported the stop.
type contextError struct {
	ctx   error
	cause error
}

func (e *contextError) Error() string {
	if e.cause == nil || errors.Is(e.cause, e.ctx) {
		return "nusadb: " + e.ctx.Error()
	}
	return fmt.Sprintf("nusadb: %v (%v)", e.ctx, e.cause)
}

func (e *contextError) Unwrap() []error {
	if e.cause == nil {
		return []error{e.ctx}
	}
	return []error{e.ctx, e.cause}
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// fail marks the connection unusable and returns err: the stream can no longer be trusted to be
// where the next request expects it.
func (c *conn) fail(err error) error {
	c.badConn = true
	return err
}

func (c *conn) send(frame []byte) error {
	if c.badConn {
		return driver.ErrBadConn
	}
	n, err := c.netConn.Write(frame)
	if err != nil {
		c.badConn = true
		if n == 0 && !isTimeout(err) {
			// Nothing reached the server, so database/sql may safely run the statement again on
			// another connection.
			return driver.ErrBadConn
		}
		return err
	}
	return nil
}

// sendAll sends a pipeline of frames in one write.
func (c *conn) sendAll(frames ...[]byte) error {
	var all []byte
	for _, f := range frames {
		all = append(all, f...)
	}
	return c.send(all)
}

func (c *conn) read() (message, error) {
	msg, err := readMessage(c.r)
	if err != nil {
		return msg, c.fail(err)
	}
	if msg.typ == bReady {
		c.lastUsed = time.Now()
		if len(msg.payload) > 0 {
			c.txStatus = msg.payload[0]
		}
	}
	return msg, nil
}

// --- context ---

// withContext runs fn, one exchange with the server, and stops it when ctx ends: the statement is
// cancelled on the server, and the connection given up if the server does not answer that either. It
// returns only once any cancel request has been dealt with, so a late one never reaches the
// statement that comes next.
func (c *conn) withContext(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return &contextError{ctx: err}
	}
	if ctx.Done() == nil {
		return fn()
	}
	finished := make(chan struct{})
	watched := make(chan struct{})
	gaveUp := false
	go func() {
		defer close(watched)
		select {
		case <-finished:
			return
		case <-ctx.Done():
		}
		grace := time.NewTimer(cancelGrace)
		defer grace.Stop()
		for {
			if c.hasKey {
				c.sendCancel()
			}
			select {
			case <-finished:
				return
			case <-grace.C:
				gaveUp = true
				_ = c.netConn.SetDeadline(time.Unix(1, 0))
				return
			case <-time.After(cancelRetry):
			}
		}
	}()
	err := fn()
	close(finished)
	<-watched
	if gaveUp {
		// Even if the reply came through in the end, the socket now has a past deadline.
		c.badConn = true
	}
	if err == nil {
		return nil
	}
	ctxErr := ctx.Err()
	var serverErr *Error
	if ctxErr != nil && (gaveUp || (errors.As(err, &serverErr) && serverErr.Code == codeQueryCanceled)) {
		return &contextError{ctx: ctxErr, cause: err}
	}
	return err
}

// sendCancel asks the server, over a connection of its own, to stop this connection's statement
// (docs/wire-protocol.md §13). Best effort: errors are ignored. The server acts on the request
// before it closes that connection, so waiting for the close means the cancel has landed.
func (c *conn) sendCancel() {
	ctx, cancel := context.WithTimeout(context.Background(), cancelDialTimeout)
	defer cancel()
	side, err := c.cfg.dial(ctx)
	if err != nil {
		return
	}
	defer side.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = side.SetDeadline(deadline)
	}
	if _, err := side.Write(encCancel(c.pid, c.secret)); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, side)
}

// --- results ---

// column is what the server says about one result column.
type column struct {
	name string
	// typ is the canonical type name, "" when the server answered with the untyped (1.0) row
	// description.
	typ string
	// The rest comes with protocol 1.4; hasMeta tells whether it did.
	hasMeta     bool
	modifier    int32
	nullability byte
}

// resultSet is one collected statement result.
type resultSet struct {
	columns []column
	rows    [][][]byte
}

// response is everything a request produced: a result set per statement that returns rows, and the
// tag of the last statement.
type response struct {
	sets []*resultSet
	tag  string
	// paramTypes are the parameter type tags of a described statement.
	paramTypes []byte
}

// rows hands the result sets to database/sql.
func (r *response) rows() *rows {
	sets := r.sets
	if len(sets) == 0 {
		sets = []*resultSet{{}}
	}
	return &rows{sets: sets}
}

// decodeColumns reads a row description of any of the three forms (docs/wire-protocol.md §9).
func decodeColumns(msg message) ([]column, error) {
	rd := msg.reader()
	n, err := rd.u16()
	if err != nil {
		return nil, err
	}
	columns := make([]column, n)
	for i := range columns {
		col := &columns[i]
		if col.name, err = rd.str(); err != nil {
			return nil, err
		}
		if msg.typ == bRowDescription {
			continue
		}
		tag, err := rd.u8()
		if err != nil {
			return nil, err
		}
		col.typ = typeName(tag)
		if msg.typ != bRowDescriptionMeta {
			continue
		}
		metaLen, err := rd.u16()
		if err != nil {
			return nil, err
		}
		// Read through a reader of its own: a later revision may append fields.
		raw, err := rd.take(int(metaLen))
		if err != nil {
			return nil, err
		}
		meta := &reader{buf: raw}
		modifier, err := meta.u32()
		if err != nil {
			return nil, err
		}
		flags, err := meta.u8()
		if err != nil {
			return nil, err
		}
		col.hasMeta, col.modifier, col.nullability = true, int32(modifier), flags&0b11
	}
	return columns, nil
}

// readUntilReady collects a request's replies up to ReadyForQuery. A server error is returned once
// the server is ready again, so the connection stays usable after it.
func (c *conn) readUntilReady() (*response, error) {
	resp := &response{}
	var set *resultSet
	var failure error
	for {
		msg, err := c.read()
		if err != nil {
			return nil, err
		}
		switch msg.typ {
		case bRowDescription, bRowDescriptionTyped, bRowDescriptionMeta:
			columns, err := decodeColumns(msg)
			if err != nil {
				return nil, c.fail(err)
			}
			set = &resultSet{columns: columns}
			resp.sets = append(resp.sets, set)
		case bDataRow:
			fields, err := msg.reader().decodeFields()
			if err != nil {
				return nil, c.fail(err)
			}
			if set == nil {
				return nil, c.fail(errors.New("nusadb: a row arrived before its description"))
			}
			set.rows = append(set.rows, fields)
		case bCommandComplete:
			if resp.tag, err = msg.reader().str(); err != nil {
				return nil, c.fail(err)
			}
			set = nil
		case bParamDesc:
			if resp.paramTypes, err = decodeParamTypes(msg); err != nil {
				return nil, c.fail(err)
			}
		case bNotification:
			// A pending LISTEN/NOTIFY message can lead the next query's response; buffer it.
			note, err := decodeNotification(msg)
			if err != nil {
				return nil, c.fail(err)
			}
			c.notifications = append(c.notifications, note)
		case bCopyIn:
			// The server now waits for data that will never come: refuse, or both sides wait.
			failure = errors.New("nusadb: COPY ... FROM STDIN needs CopyIn")
			if err := c.send(encCopyFail("the statement was not run through CopyIn")); err != nil {
				return nil, err
			}
		case bCopyOut:
			failure = errors.New("nusadb: COPY ... TO STDOUT needs CopyTo")
		case bError:
			if failure == nil {
				failure = readError(msg)
			}
		case bReady:
			if failure != nil {
				return nil, failure
			}
			return resp, nil
		}
	}
}

// decodeParamTypes reads a ParameterDescription. Before protocol 1.4 it is a count alone, which
// leaves every type unknown.
func decodeParamTypes(msg message) ([]byte, error) {
	rd := msg.reader()
	n, err := rd.u16()
	if err != nil {
		return nil, err
	}
	types := make([]byte, n)
	copy(types, rd.rest())
	return types, nil
}

// --- requests ---

func (c *conn) freshName(prefix string) string {
	id := atomic.AddUint64(&c.nextName, 1)
	return fmt.Sprintf("nusa_%s_%d", prefix, id)
}

func (c *conn) simpleQuery(query string) (*response, error) {
	if err := c.send(encQuery(query)); err != nil {
		return nil, err
	}
	return c.readUntilReady()
}

func (c *conn) extendedQuery(query string, args []driver.Value) (*response, error) {
	var types []byte
	if dependOnTypes(args) {
		described, err := c.parse("", query)
		if err != nil {
			return nil, err
		}
		types = described
	}
	p := encodeArgs(args, types)
	if err := c.sendAll(
		encParse("", query, p.tags),
		encBind("", "", p.values, p.present),
		encDescribePortal(""),
		encExecute("", 0),
		encSync(),
	); err != nil {
		return nil, err
	}
	return c.readUntilReady()
}

// parse stores query as the named statement and returns the types the server gives its parameters,
// from where each is used: 0 for one it cannot tell.
func (c *conn) parse(name, query string) ([]byte, error) {
	if err := c.sendAll(encParse(name, query, nil), encDescribeStatement(name), encSync()); err != nil {
		return nil, err
	}
	resp, err := c.readUntilReady()
	if err != nil {
		return nil, err
	}
	return resp.paramTypes, nil
}

func (c *conn) runQuery(query string, args []driver.Value) (*response, error) {
	if len(args) == 0 {
		return c.simpleQuery(query)
	}
	return c.extendedQuery(query, args)
}

// --- database/sql/driver.Conn ---

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	s := &stmt{conn: c, name: c.freshName("stmt"), query: query}
	err := c.withContext(ctx, func() (err error) {
		s.types, err = c.parse(s.name, query) // surfaces a parse error
		return err
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (c *conn) Close() error {
	_ = c.send(encTerminate())
	return c.netConn.Close()
}

// Begin starts a transaction (sends BEGIN); the returned Tx commits/rolls it back.
func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts a transaction at the isolation level and in the access mode asked for. A level the
// server does not have is refused rather than replaced by another.
func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	begin := "BEGIN"
	switch level := sql.IsolationLevel(opts.Isolation); level {
	case sql.LevelDefault:
	case sql.LevelReadUncommitted, sql.LevelReadCommitted, sql.LevelRepeatableRead, sql.LevelSerializable:
		begin += " ISOLATION LEVEL " + level.String()
	default:
		return nil, fmt.Errorf("nusadb: unsupported isolation level %s", level)
	}
	if opts.ReadOnly {
		begin += " READ ONLY"
	}
	err := c.withContext(ctx, func() error {
		_, err := c.simpleQuery(begin)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &nusaTx{conn: c}, nil
}

// nusaTx is a database/sql transaction over one connection.
type nusaTx struct {
	conn *conn
}

// Commit ends the transaction. After a failed statement the server answers COMMIT by rolling back,
// and says so only in the command tag: that is an error here, as nothing was committed.
func (t *nusaTx) Commit() error {
	failed := t.conn.txStatus == txFailed
	resp, err := t.conn.simpleQuery("COMMIT")
	if err != nil {
		return err
	}
	if failed || resp.tag == "ROLLBACK" {
		return &Error{Code: codeFailedTx, Message: "an earlier statement failed, so the transaction was rolled back instead of committed"}
	}
	return nil
}

func (t *nusaTx) Rollback() error {
	_, err := t.conn.simpleQuery("ROLLBACK")
	return err
}

// Ping verifies the connection with a trivial query.
func (c *conn) Ping(ctx context.Context) error {
	err := c.withContext(ctx, func() error {
		_, err := c.simpleQuery("SELECT 1")
		return err
	})
	if err != nil && c.badConn && ctx.Err() == nil {
		return driver.ErrBadConn // database/sql tries another connection
	}
	return err
}

// IsValid lets database/sql discard, instead of pooling, a connection that hit a transport error or
// that was left inside a transaction opened by hand: the next user would run in it unawares.
func (c *conn) IsValid() bool { return !c.badConn && c.txStatus == txIdle }

// ResetSession runs before a pooled connection is used again. A connection whose server went away
// while it was idle is replaced here, before a statement is lost on it.
func (c *conn) ResetSession(context.Context) error {
	if c.badConn || (time.Since(c.lastUsed) >= idleCheckAfter && !c.alive()) {
		c.badConn = true
		return driver.ErrBadConn
	}
	return nil
}

// alive looks for a sign that the server closed the connection: the end of the stream, or the error
// it sends just before. No news within a moment is good news. It consumes nothing.
func (c *conn) alive() bool {
	if err := c.netConn.SetReadDeadline(time.Now().Add(idleCheckWait)); err != nil {
		return false
	}
	next, err := c.r.Peek(1)
	if resetErr := c.netConn.SetReadDeadline(time.Time{}); resetErr != nil {
		return false
	}
	if err != nil {
		return isTimeout(err)
	}
	return next[0] != bError
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	var resp *response
	err := c.withContext(ctx, func() (err error) {
		resp, err = c.runQuery(query, namedToValues(args))
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp.rows(), nil
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	var resp *response
	err := c.withContext(ctx, func() (err error) {
		resp, err = c.runQuery(query, namedToValues(args))
		return err
	})
	if err != nil {
		return nil, err
	}
	return result{affected: parseAffected(resp.tag)}, nil
}

// --- database/sql/driver.Stmt ---

type stmt struct {
	conn  *conn
	name  string
	query string
	// types are the parameter types the server gave when the statement was prepared.
	types []byte
	// declared are the types the server-side statement was last parsed with; stale when that is
	// not known any more.
	declared []byte
	stale    bool
}

// Close frees the statement on the server.
func (s *stmt) Close() error {
	if s.conn.badConn {
		return nil
	}
	if err := s.conn.sendAll(encCloseStatement(s.name), encSync()); err != nil {
		return err
	}
	_, err := s.conn.readUntilReady()
	return err
}

func (s *stmt) NumInput() int { return -1 } // variable; database/sql skips arg-count checks

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	resp, err := s.run(args)
	if err != nil {
		return nil, err
	}
	return result{affected: parseAffected(resp.tag)}, nil
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	resp, err := s.run(args)
	if err != nil {
		return nil, err
	}
	return resp.rows(), nil
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	var res driver.Result
	err := s.conn.withContext(ctx, func() (err error) {
		res, err = s.Exec(namedToValues(args))
		return err
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	var res driver.Rows
	err := s.conn.withContext(ctx, func() (err error) {
		res, err = s.Query(namedToValues(args))
		return err
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (s *stmt) run(args []driver.Value) (*response, error) {
	p := encodeArgs(args, s.types)
	// A parameter's type is declared when a statement is parsed, so arguments of other types than
	// last time need it parsed again. A NULL fits whatever was declared.
	same := !s.stale
	for i, tag := range p.tags {
		declared := byte(tagUnknown)
		if i < len(s.declared) {
			declared = s.declared[i]
		}
		if !p.present[i] {
			p.tags[i] = declared
		} else if tag != declared {
			same = false
		}
	}
	var frames [][]byte
	if !same {
		frames = append(frames, encCloseStatement(s.name), encParse(s.name, s.query, p.tags))
		s.stale = true
	}
	frames = append(frames,
		encBind("", s.name, p.values, p.present),
		encDescribePortal(""),
		encExecute("", 0),
		encSync(),
	)
	if err := s.conn.sendAll(frames...); err != nil {
		return nil, err
	}
	resp, err := s.conn.readUntilReady()
	if err != nil {
		return nil, err
	}
	if !same {
		s.declared, s.stale = p.tags, false
	}
	return resp, nil
}

// --- database/sql/driver.Rows ---

type rows struct {
	// sets are the result sets not yet left behind; the first is the current one.
	sets []*resultSet
	pos  int
}

func (r *rows) Columns() []string {
	names := make([]string, len(r.sets[0].columns))
	for i, col := range r.sets[0].columns {
		names[i] = col.name
	}
	return names
}

func (r *rows) Close() error { return nil }

// HasNextResultSet and NextResultSet implement driver.RowsNextResultSet: a query holding several
// statements gives one result set for each that returns rows.
func (r *rows) HasNextResultSet() bool { return len(r.sets) > 1 }

func (r *rows) NextResultSet() error {
	if len(r.sets) < 2 {
		return io.EOF
	}
	r.sets, r.pos = r.sets[1:], 0
	return nil
}

func (r *rows) column(index int) column {
	if columns := r.sets[0].columns; index >= 0 && index < len(columns) {
		return columns[index]
	}
	return column{}
}

// ColumnTypeDatabaseTypeName implements driver.RowsColumnTypeDatabaseTypeName: the NusaDB type name
// of column index (protocol 1.1, R42-B.03), or "" if the server did not report it.
func (r *rows) ColumnTypeDatabaseTypeName(index int) string { return r.column(index).typ }

// ColumnTypeNullable implements driver.RowsColumnTypeNullable. ok is false for an expression, and
// for a server older than protocol 1.4.
func (r *rows) ColumnTypeNullable(index int) (nullable, ok bool) {
	switch r.column(index).nullability {
	case 1:
		return false, true
	case 2:
		return true, true
	default:
		return false, false
	}
}

// ColumnTypeLength implements driver.RowsColumnTypeLength: n of a VARCHAR(n) or CHAR(n).
func (r *rows) ColumnTypeLength(index int) (length int64, ok bool) {
	col := r.column(index)
	if !col.hasMeta || col.modifier < 0 || col.typ != "TEXT" {
		return 0, false
	}
	return int64(col.modifier), true
}

// ColumnTypePrecisionScale implements driver.RowsColumnTypePrecisionScale: p and s of NUMERIC(p, s).
func (r *rows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	col := r.column(index)
	if !col.hasMeta || col.modifier < 0 || col.typ != "NUMERIC" {
		return 0, 0, false
	}
	return int64(col.modifier >> 16), int64(col.modifier & 0xffff), true
}

func (r *rows) Next(dest []driver.Value) error {
	set := r.sets[0]
	if r.pos >= len(set.rows) {
		return io.EOF
	}
	row := set.rows[r.pos]
	set.rows[r.pos] = nil // let a large result be freed as it is read
	r.pos++
	for i := range dest {
		if i >= len(row) || row[i] == nil {
			dest[i] = nil
			continue
		}
		dest[i] = decodeCell(row[i], r.column(i).typ)
	}
	return nil
}

var (
	_ driver.ConnBeginTx                    = (*conn)(nil)
	_ driver.SessionResetter                = (*conn)(nil)
	_ driver.RowsNextResultSet              = (*rows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
	_ driver.RowsColumnTypeNullable         = (*rows)(nil)
	_ driver.RowsColumnTypeLength           = (*rows)(nil)
	_ driver.RowsColumnTypePrecisionScale   = (*rows)(nil)
)

// looksLikeBigInt tells a number that fits BIGINT but not INTEGER.
func looksLikeBigInt(s string) bool {
	if len(s) < 10 {
		return false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && int64(int32(n)) != n
}
