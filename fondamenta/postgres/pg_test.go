package postgres

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseDSN(t *testing.T) {
	cfg, err := ParseDSN("postgres://gondolier:s3cr3t@db.internal:5433/cd_prod?sslmode=disable")
	if err != nil {
		t.Fatalf("ParseDSN error: %v", err)
	}
	if cfg.Host != "db.internal" || cfg.Port != "5433" || cfg.User != "gondolier" || cfg.Password != "s3cr3t" || cfg.Database != "cd_prod" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
}

func TestSCRAMHandshakeAndExtendedQueryProtocol(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	const wantPass = "gondolier-secret"
	salt := []byte("0123456789abcdef")
	const iters = 4096

	var (
		mu      sync.Mutex
		kvStore = map[string]string{}
	)

	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go serveMockPGConn(t, nc, wantPass, salt, iters, &mu, kvStore)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dsn := "postgres://gondolier:" + wantPass + "@" + ln.Addr().String() + "/gondolier?sslmode=disable"
	pool, err := Connect(ctx, dsn, 4)
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer pool.Close()

	tag, err := pool.Exec(ctx, "UPSERT_KV", "archivio/apps.json", "demo", `{"name":"demo"}`)
	if err != nil {
		t.Fatalf("Exec failed: %v", err)
	}
	if tag != "INSERT 0 1" {
		t.Fatalf("expected tag INSERT 0 1, got %q", tag)
	}

	rows, err := pool.Query(ctx, "GET_KV", "archivio/apps.json", "demo")
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != `{"name":"demo"}` {
		t.Fatalf("unexpected rows: %+v", rows)
	}
}

func serveMockPGConn(
	t *testing.T,
	nc net.Conn,
	password string,
	salt []byte,
	iters int,
	mu *sync.Mutex,
	kvStore map[string]string,
) {
	defer nc.Close()

	// 1. Read StartupMessage (no type byte: uint32 length + uint32 proto + cstrings)
	var lenBuf [4]byte
	if _, err := io.ReadFull(nc, lenBuf[:]); err != nil {
		return
	}
	sLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	startup := make([]byte, sLen-4)
	if _, err := io.ReadFull(nc, startup); err != nil {
		return
	}

	// 2. Challenge client with AuthenticationSASL (SCRAM-SHA-256)
	var saslReq bytes.Buffer
	_ = binary.Write(&saslReq, binary.BigEndian, uint32(10))
	saslReq.WriteString("SCRAM-SHA-256\x00\x00")
	writeServerMsg(nc, 'R', saslReq.Bytes())

	// Read SASLInitialResponse ('p')
	typ, initPkt, err := readClientMsg(nc)
	if err != nil || typ != 'p' {
		return
	}
	nulIdx := bytes.IndexByte(initPkt, 0)
	if nulIdx < 0 || nulIdx+5 > len(initPkt) {
		return
	}
	clientFirst := string(initPkt[nulIdx+5:]) // skip mechanism\0 + int32 len
	clientFirstBare := strings.TrimPrefix(clientFirst, "n,,")
	parts := strings.Split(clientFirstBare, ",")
	clientNonce := strings.TrimPrefix(parts[1], "r=")
	combinedNonce := clientNonce + "srvnonce"

	serverFirst := "r=" + combinedNonce + ",s=" + base64.StdEncoding.EncodeToString(salt) + ",i=4096"
	var contBuf bytes.Buffer
	_ = binary.Write(&contBuf, binary.BigEndian, uint32(11))
	contBuf.WriteString(serverFirst)
	writeServerMsg(nc, 'R', contBuf.Bytes())

	// Read SASLResponse ('p')
	typ, respPkt, err := readClientMsg(nc)
	if err != nil || typ != 'p' {
		return
	}
	clientFinal := string(respPkt)
	idxP := strings.LastIndex(clientFinal, ",p=")
	withoutProof := clientFinal[:idxP]
	gotProof, _ := base64.StdEncoding.DecodeString(clientFinal[idxP+3:])

	salted := pbkdf2SHA256([]byte(password), salt, iters)
	clientKey := hmacSum(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	authMsg := clientFirstBare + "," + serverFirst + "," + withoutProof
	clientSig := hmacSum(storedKey[:], []byte(authMsg))

	recoveredKey := make([]byte, len(clientKey))
	for i := range clientKey {
		recoveredKey[i] = gotProof[i] ^ clientSig[i]
	}
	checkHash := sha256.Sum256(recoveredKey)
	if !hmac.Equal(checkHash[:], storedKey[:]) {
		t.Errorf("SCRAM client proof mismatch")
		return
	}

	serverKey := hmacSum(salted, []byte("Server Key"))
	serverSig := hmacSum(serverKey, []byte(authMsg))
	var finalBuf bytes.Buffer
	_ = binary.Write(&finalBuf, binary.BigEndian, uint32(12))
	finalBuf.WriteString("v=" + base64.StdEncoding.EncodeToString(serverSig))
	writeServerMsg(nc, 'R', finalBuf.Bytes())

	var okBuf bytes.Buffer
	_ = binary.Write(&okBuf, binary.BigEndian, uint32(0))
	writeServerMsg(nc, 'R', okBuf.Bytes())
	writeServerMsg(nc, 'Z', []byte{'I'})

	// Handle Extended Query loop (Parse, Bind, Describe, Execute, Sync)
	var lastSQL string
	var lastArgs []string
	for {
		mType, payload, err := readClientMsg(nc)
		if err != nil {
			return
		}
		switch mType {
		case 'P':
			// unnamed\0 + sql\0 + int16(0)
			s := payload[1:]
			end := bytes.IndexByte(s, 0)
			lastSQL = string(s[:end])
			writeServerMsg(nc, '1', nil) // ParseComplete
		case 'B':
			// portal\0 + stmt\0 + uint16 fmtCnt + ... + uint16 argCnt + args
			off := 2
			fmtCnt := int(binary.BigEndian.Uint16(payload[off : off+2]))
			off += 2 + fmtCnt*2
			argCnt := int(binary.BigEndian.Uint16(payload[off : off+2]))
			off += 2
			lastArgs = make([]string, 0, argCnt)
			for i := 0; i < argCnt; i++ {
				aLen := int(binary.BigEndian.Uint32(payload[off : off+4]))
				off += 4
				lastArgs = append(lastArgs, string(payload[off:off+aLen]))
				off += aLen
			}
			writeServerMsg(nc, '2', nil) // BindComplete
		case 'D':
			writeServerMsg(nc, 'n', nil) // NoData
		case 'E':
			switch {
			case strings.HasPrefix(lastSQL, "CREATE "):
				writeServerMsg(nc, 'C', []byte("CREATE TABLE\x00"))
			case lastSQL == "UPSERT_KV" && len(lastArgs) == 3:
				mu.Lock()
				kvStore[lastArgs[0]+"|"+lastArgs[1]] = lastArgs[2]
				mu.Unlock()
				writeServerMsg(nc, 'C', []byte("INSERT 0 1\x00"))
			case lastSQL == "GET_KV" && len(lastArgs) == 2:
				mu.Lock()
				val, ok := kvStore[lastArgs[0]+"|"+lastArgs[1]]
				mu.Unlock()
				if ok {
					var dr bytes.Buffer
					_ = binary.Write(&dr, binary.BigEndian, uint16(1))
					_ = binary.Write(&dr, binary.BigEndian, uint32(len(val)))
					dr.WriteString(val)
					writeServerMsg(nc, 'D', dr.Bytes())
				}
				writeServerMsg(nc, 'C', []byte("SELECT 1\x00"))
			default:
				writeServerMsg(nc, 'C', []byte("OK\x00"))
			}
		case 'S':
			writeServerMsg(nc, 'Z', []byte{'I'})
		case 'X':
			return
		}
	}
}

func writeServerMsg(nc net.Conn, typ byte, body []byte) {
	var buf bytes.Buffer
	appendMsg(&buf, typ, body)
	_, _ = nc.Write(buf.Bytes())
}

func readClientMsg(nc net.Conn) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(nc, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5]))
	body := make([]byte, n-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(nc, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}
