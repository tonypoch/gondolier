package postgres

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/trace"
)

// Config holds parsed PostgreSQL connection parameters.
type Config struct {
	Host     string
	Port     string
	User     string
	Password string
	Database string
	SSLMode  string
}

// ParseDSN parses a postgres:// or postgresql:// connection URL.
func ParseDSN(dsn string) (Config, error) {
	u, err := url.Parse(strings.TrimSpace(dsn))
	if err != nil {
		return Config{}, fmt.Errorf("parse postgres DSN: %w", err)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return Config{}, fmt.Errorf("unsupported postgres scheme %q", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		host = "127.0.0.1"
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	user := "postgres"
	pass := ""
	if u.User != nil {
		if u.User.Username() != "" {
			user = u.User.Username()
		}
		pass, _ = u.User.Password()
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "" {
		db = "gondolier"
	}
	sslMode := u.Query().Get("sslmode")
	if sslMode == "" {
		sslMode = "disable"
	}
	return Config{
		Host:     host,
		Port:     port,
		User:     user,
		Password: pass,
		Database: db,
		SSLMode:  sslMode,
	}, nil
}

// Pool manages a pool of pure-Go PostgreSQL v3 wire-protocol connections.
type Pool struct {
	cfg    Config
	sem    chan struct{}
	idle   chan *pgConn
	mu     sync.Mutex
	closed bool
}

// Connect opens a connection pool, waits up to timeout for PostgreSQL readiness, and initializes schema.
func Connect(ctx context.Context, dsn string, maxConns int) (*Pool, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	if maxConns <= 0 {
		maxConns = 10
	}
	p := &Pool{
		cfg:  cfg,
		sem:  make(chan struct{}, maxConns),
		idle: make(chan *pgConn, maxConns),
	}

	var lastErr error
	deadline := time.Now().Add(30 * time.Second)
	for {
		if err := p.EnsureSchema(ctx); err == nil {
			return p, nil
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, fmt.Errorf("connect postgres (%s:%s/%s): %w", cfg.Host, cfg.Port, cfg.Database, lastErr)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// EnsureSchema applies all versioned Gondolier PostgreSQL schema migrations.
func (p *Pool) EnsureSchema(ctx context.Context) error {
	return p.ApplyMigrations(ctx)
}

// Close closes all pooled connections.
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	for {
		select {
		case c := <-p.idle:
			_ = c.nc.Close()
		default:
			return
		}
	}
}

// Exec executes a parameterized SQL command ($1, $2, ...) and returns the command tag.
func (p *Pool) Exec(ctx context.Context, sql string, args ...string) (string, error) {
	_, tag, err := p.doQuery(ctx, sql, args)
	return tag, err
}

// Query executes a parameterized SQL query ($1, $2, ...) and returns string rows.
func (p *Pool) Query(ctx context.Context, sql string, args ...string) ([][]string, error) {
	rows, _, err := p.doQuery(ctx, sql, args)
	return rows, err
}

// Tx represents a PostgreSQL transaction pinned to a single pooled connection.
type Tx struct {
	c *pgConn
}

// Exec executes a parameterized SQL statement within the transaction.
func (tx *Tx) Exec(ctx context.Context, sql string, args ...string) (string, error) {
	_, tag, err := tx.c.execExtended(ctx, sql, args)
	return tag, err
}

// Query executes a parameterized SQL query within the transaction.
func (tx *Tx) Query(ctx context.Context, sql string, args ...string) ([][]string, error) {
	rows, _, err := tx.c.execExtended(ctx, sql, args)
	return rows, err
}

// WithTx executes fn inside an atomic BEGIN ... COMMIT PostgreSQL transaction.
// If fn returns an error or panics, the transaction is rolled back.
func (p *Pool) WithTx(ctx context.Context, fn func(tx *Tx) error) (err error) {
	select {
	case p.sem <- struct{}{}:
		defer func() { <-p.sem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	var c *pgConn
	var isReused bool
	for attempt := 0; attempt < 2; attempt++ {
		c, isReused, err = p.acquire(ctx)
		if err != nil {
			return err
		}
		if _, _, bErr := c.execExtended(ctx, "BEGIN", nil); bErr != nil {
			_ = c.nc.Close()
			if !isReused {
				return bErr
			}
			p.drainIdle()
			continue
		}
		break
	}
	if c == nil {
		return fmt.Errorf("postgres begin transaction failed after reconnect")
	}

	tx := &Tx{c: c}
	committed := false
	defer func() {
		if r := recover(); r != nil {
			_, _, _ = c.execExtended(context.Background(), "ROLLBACK", nil)
			_ = c.nc.Close()
			panic(r)
		}
		if !committed {
			if _, _, rbErr := c.execExtended(context.Background(), "ROLLBACK", nil); rbErr != nil {
				_ = c.nc.Close()
				return
			}
			p.release(c)
		}
	}()

	if err = fn(tx); err != nil {
		return err
	}
	if _, _, cErr := c.execExtended(ctx, "COMMIT", nil); cErr != nil {
		_ = c.nc.Close()
		committed = true // prevent double-close in defer
		return cErr
	}
	committed = true
	p.release(c)
	return nil
}

func (p *Pool) doQuery(ctx context.Context, sql string, args []string) ([][]string, string, error) {
	var spanStart time.Time
	var childTC trace.Context
	traceActive := false
	if trace.OTLPEnabled() {
		if parentTC, ok := trace.FromContext(ctx); ok {
			childTC = trace.NewChild(parentTC)
			spanStart = time.Now()
			traceActive = true
		}
	}
	emitDBSpan := func(qErr error) {
		if !traceActive {
			return
		}
		op := sqlOperation(sql)
		st := trace.StatusOK
		stMsg := ""
		if qErr != nil {
			st = trace.StatusError
			stMsg = qErr.Error()
		}
		trace.RecordSpan(trace.Span{
			TraceID:      childTC.TraceID,
			SpanID:       childTC.SpanID,
			ParentSpanID: childTC.ParentSpanID,
			Name:         "postgresql." + strings.ToLower(op),
			Kind:         trace.SpanKindClient,
			StartTime:    spanStart,
			EndTime:      time.Now(),
			Attributes: []trace.Attr{
				{Key: "db.system", Value: "postgresql"},
				{Key: "db.operation", Value: op},
				{Key: "db.name", Value: p.cfg.Database},
			},
			StatusCode:    st,
			StatusMessage: stMsg,
		})
	}

	select {
	case p.sem <- struct{}{}:
		defer func() { <-p.sem }()
	case <-ctx.Done():
		emitDBSpan(ctx.Err())
		return nil, "", ctx.Err()
	}

	for attempt := 0; attempt < 2; attempt++ {
		c, isReused, err := p.acquire(ctx)
		if err != nil {
			emitDBSpan(err)
			return nil, "", err
		}
		rows, tag, qErr := c.execExtended(ctx, sql, args)
		if qErr == nil {
			p.release(c)
			emitDBSpan(nil)
			return rows, tag, nil
		}
		// If it was a SQL-level error (not a broken TCP socket), connection is still valid!
		if _, isPG := qErr.(*pgError); isPG {
			p.release(c)
			emitDBSpan(qErr)
			return nil, "", qErr
		}
		// Broken network connection: close it, drain any other stale idle connections (e.g. after PG failover), and retry with a fresh dial.
		_ = c.nc.Close()
		if !isReused {
			emitDBSpan(qErr)
			return nil, "", qErr
		}
		p.drainIdle()
	}
	err := fmt.Errorf("postgres query failed after reconnect")
	emitDBSpan(err)
	return nil, "", err
}

func sqlOperation(sql string) string {
	fields := strings.Fields(sql)
	if len(fields) == 0 {
		return "QUERY"
	}
	return strings.ToUpper(fields[0])
}

func (p *Pool) acquire(ctx context.Context) (*pgConn, bool, error) {
	select {
	case c := <-p.idle:
		return c, true, nil
	default:
	}
	c, err := dialPG(ctx, p.cfg)
	return c, false, err
}

func (p *Pool) drainIdle() {
	for {
		select {
		case c := <-p.idle:
			_ = c.nc.Close()
		default:
			return
		}
	}
}

func (p *Pool) release(c *pgConn) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		_ = c.nc.Close()
		return
	}
	select {
	case p.idle <- c:
	default:
		_ = c.nc.Close()
	}
}

type pgError struct {
	Severity string
	Code     string
	Message  string
}

func (e *pgError) Error() string {
	return fmt.Sprintf("postgres %s (%s): %s", e.Severity, e.Code, e.Message)
}

type pgConn struct {
	nc net.Conn
}

func dialPG(ctx context.Context, cfg Config) (*pgConn, error) {
	d := net.Dialer{Timeout: 8 * time.Second}
	nc, err := d.DialContext(ctx, "tcp", net.JoinHostPort(cfg.Host, cfg.Port))
	if err != nil {
		return nil, err
	}

	if cfg.SSLMode == "require" || cfg.SSLMode == "verify-full" {
		// Send SSLRequest (length=8, code=80877103)
		var sslReq [8]byte
		binary.BigEndian.PutUint32(sslReq[0:4], 8)
		binary.BigEndian.PutUint32(sslReq[4:8], 80877103)
		if _, err := nc.Write(sslReq[:]); err != nil {
			_ = nc.Close()
			return nil, err
		}
		var resp [1]byte
		if _, err := io.ReadFull(nc, resp[:]); err != nil {
			_ = nc.Close()
			return nil, err
		}
		if resp[0] != 'S' {
			_ = nc.Close()
			return nil, fmt.Errorf("postgres server rejected SSL")
		}
		tlsConn := tls.Client(nc, &tls.Config{
			ServerName:         cfg.Host,
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.SSLMode == "require",
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, err
		}
		nc = tlsConn
	}

	c := &pgConn{nc: nc}
	if err := c.handshake(ctx, cfg); err != nil {
		_ = nc.Close()
		return nil, err
	}
	return c, nil
}

func (c *pgConn) handshake(ctx context.Context, cfg Config) error {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.nc.SetDeadline(dl)
	} else {
		_ = c.nc.SetDeadline(time.Now().Add(15 * time.Second))
	}
	defer func() { _ = c.nc.SetDeadline(time.Time{}) }()

	// Build StartupMessage (protocol 3.0 = 196608)
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608))
	writeCString(&body, "user")
	writeCString(&body, cfg.User)
	writeCString(&body, "database")
	writeCString(&body, cfg.Database)
	writeCString(&body, "client_encoding")
	writeCString(&body, "UTF8")
	body.WriteByte(0)

	var frame bytes.Buffer
	_ = binary.Write(&frame, binary.BigEndian, uint32(4+body.Len()))
	frame.Write(body.Bytes())
	if _, err := c.nc.Write(frame.Bytes()); err != nil {
		return err
	}

	var scram *scramState
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			return err
		}
		switch typ {
		case 'R':
			if len(payload) < 4 {
				return fmt.Errorf("malformed auth packet")
			}
			authType := binary.BigEndian.Uint32(payload[0:4])
			switch authType {
			case 0: // AuthenticationOk
			case 3: // CleartextPassword
				var pw bytes.Buffer
				writeCString(&pw, cfg.Password)
				if err := c.writeMsg('p', pw.Bytes()); err != nil {
					return err
				}
			case 5: // MD5Password
				if len(payload) < 8 {
					return fmt.Errorf("short md5 salt")
				}
				h1 := md5.Sum([]byte(cfg.Password + cfg.User))
				h2 := md5.Sum([]byte(hex.EncodeToString(h1[:]) + string(payload[4:8])))
				var pw bytes.Buffer
				writeCString(&pw, "md5"+hex.EncodeToString(h2[:]))
				if err := c.writeMsg('p', pw.Bytes()); err != nil {
					return err
				}
			case 10: // AuthenticationSASL (SCRAM-SHA-256)
				st, initPkt, err := startSCRAM(cfg.Password)
				if err != nil {
					return err
				}
				scram = st
				if err := c.writeMsg('p', initPkt); err != nil {
					return err
				}
			case 11: // AuthenticationSASLContinue
				if scram == nil {
					return fmt.Errorf("unexpected SASLContinue")
				}
				finalPkt, err := scram.stepContinue(string(payload[4:]))
				if err != nil {
					return err
				}
				if err := c.writeMsg('p', finalPkt); err != nil {
					return err
				}
			case 12: // AuthenticationSASLFinal
				if scram != nil {
					if err := scram.verifyFinal(string(payload[4:])); err != nil {
						return err
					}
				}
			default:
				return fmt.Errorf("unsupported postgres auth method %d", authType)
			}
		case 'E':
			return parsePGError(payload)
		case 'Z': // ReadyForQuery
			return nil
		default:
			// Ignore 'S' (ParameterStatus), 'K' (BackendKeyData), 'N' (Notice)
		}
	}
}

func (c *pgConn) execExtended(ctx context.Context, sql string, args []string) ([][]string, string, error) {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.nc.SetDeadline(dl)
	} else {
		_ = c.nc.SetDeadline(time.Now().Add(20 * time.Second))
	}
	defer func() { _ = c.nc.SetDeadline(time.Time{}) }()

	var batch bytes.Buffer

	// 1. Parse ('P')
	var pBody bytes.Buffer
	pBody.WriteByte(0) // unnamed statement
	writeCString(&pBody, sql)
	_ = binary.Write(&pBody, binary.BigEndian, uint16(0))
	appendMsg(&batch, 'P', pBody.Bytes())

	// 2. Bind ('B')
	var bBody bytes.Buffer
	bBody.WriteByte(0)                                    // unnamed portal
	bBody.WriteByte(0)                                    // unnamed statement
	_ = binary.Write(&bBody, binary.BigEndian, uint16(0)) // default text format for all params
	_ = binary.Write(&bBody, binary.BigEndian, uint16(len(args)))
	for _, a := range args {
		ab := []byte(a)
		_ = binary.Write(&bBody, binary.BigEndian, uint32(len(ab)))
		bBody.Write(ab)
	}
	_ = binary.Write(&bBody, binary.BigEndian, uint16(0)) // default text format for all result columns
	appendMsg(&batch, 'B', bBody.Bytes())

	// 3. Describe ('D') portal
	appendMsg(&batch, 'D', []byte{'P', 0})

	// 4. Execute ('E')
	var eBody bytes.Buffer
	eBody.WriteByte(0) // unnamed portal
	_ = binary.Write(&eBody, binary.BigEndian, uint32(0))
	appendMsg(&batch, 'E', eBody.Bytes())

	// 5. Sync ('S')
	appendMsg(&batch, 'S', nil)

	if _, err := c.nc.Write(batch.Bytes()); err != nil {
		return nil, "", err
	}

	var (
		rows   [][]string
		cmdTag string
		sqlErr error
	)
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			return nil, "", err
		}
		switch typ {
		case 'D': // DataRow
			if len(payload) < 2 {
				continue
			}
			nCols := int(binary.BigEndian.Uint16(payload[0:2]))
			row := make([]string, 0, nCols)
			off := 2
			for i := 0; i < nCols && off+4 <= len(payload); i++ {
				cLen := int32(binary.BigEndian.Uint32(payload[off : off+4]))
				off += 4
				if cLen < 0 {
					row = append(row, "")
				} else if off+int(cLen) <= len(payload) {
					row = append(row, string(payload[off:off+int(cLen)]))
					off += int(cLen)
				}
			}
			rows = append(rows, row)
		case 'C': // CommandComplete
			cmdTag = strings.TrimRight(string(payload), "\x00")
		case 'E': // ErrorResponse — record error and continue draining until 'Z'
			sqlErr = parsePGError(payload)
		case 'Z': // ReadyForQuery
			return rows, cmdTag, sqlErr
		}
	}
}

func (c *pgConn) writeMsg(typ byte, body []byte) error {
	var buf bytes.Buffer
	appendMsg(&buf, typ, body)
	_, err := c.nc.Write(buf.Bytes())
	return err
}

func (c *pgConn) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.nc, hdr[:]); err != nil {
		return 0, nil, err
	}
	msgLen := int(binary.BigEndian.Uint32(hdr[1:5]))
	if msgLen < 4 || msgLen > 64<<20 {
		return 0, nil, fmt.Errorf("invalid postgres frame length %d", msgLen)
	}
	payload := make([]byte, msgLen-4)
	if len(payload) > 0 {
		if _, err := io.ReadFull(c.nc, payload); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], payload, nil
}

func appendMsg(buf *bytes.Buffer, typ byte, body []byte) {
	buf.WriteByte(typ)
	_ = binary.Write(buf, binary.BigEndian, uint32(4+len(body)))
	if len(body) > 0 {
		buf.Write(body)
	}
}

func writeCString(buf *bytes.Buffer, s string) {
	buf.WriteString(s)
	buf.WriteByte(0)
}

func parsePGError(payload []byte) *pgError {
	pe := &pgError{Severity: "ERROR"}
	for _, field := range bytes.Split(payload, []byte{0}) {
		if len(field) < 2 {
			continue
		}
		val := string(field[1:])
		switch field[0] {
		case 'S':
			pe.Severity = val
		case 'C':
			pe.Code = val
		case 'M':
			pe.Message = val
		}
	}
	return pe
}

// --- RFC 5802 SCRAM-SHA-256 implementation ---

type scramState struct {
	password        string
	clientNonce     string
	clientFirstBare string
	saltedPassword  []byte
	authMessage     string
}

func startSCRAM(password string) (*scramState, []byte, error) {
	nb := make([]byte, 18)
	if _, err := rand.Read(nb); err != nil {
		return nil, nil, err
	}
	nonce := base64.StdEncoding.EncodeToString(nb)
	bare := "n=,r=" + nonce
	initialResp := []byte("n,," + bare)

	var pkt bytes.Buffer
	writeCString(&pkt, "SCRAM-SHA-256")
	_ = binary.Write(&pkt, binary.BigEndian, uint32(len(initialResp)))
	pkt.Write(initialResp)

	return &scramState{
		password:        password,
		clientNonce:     nonce,
		clientFirstBare: bare,
	}, pkt.Bytes(), nil
}

func (s *scramState) stepContinue(serverFirst string) ([]byte, error) {
	attrs := map[string]string{}
	for _, part := range strings.Split(serverFirst, ",") {
		if idx := strings.IndexByte(part, '='); idx > 0 {
			attrs[part[:idx]] = part[idx+1:]
		}
	}
	combinedNonce := attrs["r"]
	if !strings.HasPrefix(combinedNonce, s.clientNonce) {
		return nil, fmt.Errorf("SCRAM server nonce mismatch")
	}
	salt, err := base64.StdEncoding.DecodeString(attrs["s"])
	if err != nil {
		return nil, err
	}
	iters, err := strconv.Atoi(attrs["i"])
	if err != nil || iters < 1 {
		return nil, fmt.Errorf("invalid SCRAM iteration count")
	}

	s.saltedPassword = pbkdf2SHA256([]byte(s.password), salt, iters)
	clientKey := hmacSum(s.saltedPassword, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)

	withoutProof := "c=biws,r=" + combinedNonce
	s.authMessage = s.clientFirstBare + "," + serverFirst + "," + withoutProof

	clientSig := hmacSum(storedKey[:], []byte(s.authMessage))
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ clientSig[i]
	}

	clientFinal := withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
	return []byte(clientFinal), nil
}

func (s *scramState) verifyFinal(serverFinal string) error {
	if !strings.HasPrefix(serverFinal, "v=") {
		return nil
	}
	gotSig, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(serverFinal, "v="))
	if err != nil {
		return err
	}
	serverKey := hmacSum(s.saltedPassword, []byte("Server Key"))
	wantSig := hmacSum(serverKey, []byte(s.authMessage))
	if !hmac.Equal(gotSig, wantSig) {
		return fmt.Errorf("SCRAM server signature verification failed")
	}
	return nil
}

func pbkdf2SHA256(password, salt []byte, iterations int) []byte {
	mac := hmac.New(sha256.New, password)
	mac.Write(salt)
	mac.Write([]byte{0, 0, 0, 1}) // block index 1 (32 bytes = SHA-256 block size)
	u := mac.Sum(nil)
	out := make([]byte, len(u))
	copy(out, u)

	for i := 2; i <= iterations; i++ {
		mac.Reset()
		mac.Write(u)
		u = mac.Sum(u[:0])
		for j := range out {
			out[j] ^= u[j]
		}
	}
	return out
}

func hmacSum(key, msg []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(msg)
	return mac.Sum(nil)
}
