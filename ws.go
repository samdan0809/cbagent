// Minimal WebSocket client, text frames only, pure stdlib.
package main

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

var errWSClosed = errors.New("websocket closed")

// CloseError carries the server's close code (e.g. 4401 unauthorized).
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("websocket closed (code %d): %s", e.Code, e.Reason)
}

type wsConn struct {
	conn   net.Conn
	br     *bufio.Reader
	wmu    sync.Mutex
	cmu    sync.Mutex
	closed bool
}

func wsDial(addr, path string) (*wsConn, error) {
	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		conn.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(nonce)
	req := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + addr + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Origin: http://" + addr + "\r\n\r\n"
	conn.SetDeadline(time.Now().Add(15 * time.Second))
	if _, err := conn.Write([]byte(req)); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReaderSize(conn, 64*1024)
	status, headers, err := readHTTPHead(br)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if status != "101" {
		conn.Close()
		return nil, fmt.Errorf("websocket upgrade failed: HTTP %s", status)
	}
	want := base64.StdEncoding.EncodeToString(sha1Sum(key + wsGUID))
	if headers["sec-websocket-accept"] != want {
		conn.Close()
		return nil, errors.New("websocket accept key mismatch")
	}
	conn.SetDeadline(time.Time{})
	return &wsConn{conn: conn, br: br}, nil
}

func sha1Sum(s string) []byte {
	h := sha1.Sum([]byte(s))
	return h[:]
}

func readHTTPHead(br *bufio.Reader) (status string, headerText map[string]string, err error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return "", nil, err
	}
	parts := strings.Fields(line)
	if len(parts) >= 2 {
		status = parts[1]
	}
	headerText = map[string]string{}
	for {
		line, err = br.ReadString('\n')
		if err != nil {
			return "", nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			return status, headerText, nil
		}
		if i := strings.Index(line, ":"); i > 0 {
			headerText[strings.ToLower(strings.TrimSpace(line[:i]))] = strings.TrimSpace(line[i+1:])
		}
	}
}

// ReadText blocks until one complete text message arrives (handles fragmentation,
// answers server pings, converts close frames to CloseError).
func (w *wsConn) ReadText() ([]byte, error) {
	var msg []byte
	for {
		h := make([]byte, 2)
		if _, err := io.ReadFull(w.br, h); err != nil {
			return nil, err
		}
		fin := h[0]&0x80 != 0
		op := h[0] & 0x0f
		masked := h[1]&0x80 != 0
		length := int64(h[1] & 0x7f)
		switch length {
		case 126:
			b := make([]byte, 2)
			if _, err := io.ReadFull(w.br, b); err != nil {
				return nil, err
			}
			length = int64(binary.BigEndian.Uint16(b))
		case 127:
			b := make([]byte, 8)
			if _, err := io.ReadFull(w.br, b); err != nil {
				return nil, err
			}
			length = int64(binary.BigEndian.Uint64(b))
		}
		if length > 128<<20 {
			return nil, fmt.Errorf("frame too large: %d", length)
		}
		var mask []byte
		if masked {
			mask = make([]byte, 4)
			if _, err := io.ReadFull(w.br, mask); err != nil {
				return nil, err
			}
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(w.br, payload); err != nil {
			return nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= mask[i%4]
			}
		}
		switch op {
		case 0x1, 0x2, 0x0: // text / binary / continuation
			msg = append(msg, payload...)
			if fin {
				return msg, nil
			}
		case 0x8: // close
			code := 0
			reason := ""
			if len(payload) >= 2 {
				code = int(binary.BigEndian.Uint16(payload[:2]))
				reason = string(payload[2:])
			}
			w.writeControl(0x8, payload)
			w.markClosed()
			return nil, &CloseError{Code: code, Reason: reason}
		case 0x9: // ping -> pong
			w.writeControl(0xA, payload)
		case 0xA: // pong
			// ignore
		default:
			return nil, fmt.Errorf("unsupported opcode %d", op)
		}
	}
}

func (w *wsConn) markClosed() {
	w.cmu.Lock()
	w.closed = true
	w.cmu.Unlock()
}

func (w *wsConn) writeFrame(op byte, payload []byte) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	w.cmu.Lock()
	closed := w.closed
	w.cmu.Unlock()
	if closed {
		return errWSClosed
	}
	mask := make([]byte, 4)
	rand.Read(mask)
	head := []byte{0x80 | op}
	n := len(payload)
	switch {
	case n < 126:
		head = append(head, byte(0x80|n))
	case n < 65536:
		head = append(head, 0x80|126, 0, 0)
		binary.BigEndian.PutUint16(head[2:], uint16(n))
	default:
		head = append(head, 0x80|127, 0, 0, 0, 0, 0, 0, 0, 0)
		binary.BigEndian.PutUint64(head[2:], uint64(n))
	}
	buf := make([]byte, 0, len(head)+4+n)
	buf = append(buf, head...)
	buf = append(buf, mask...)
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	buf = append(buf, masked...)
	w.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_, err := w.conn.Write(buf)
	if err != nil {
		w.markClosed()
	}
	return err
}

func (w *wsConn) writeControl(op byte, payload []byte) {
	w.writeFrame(op, payload) // best effort
}

func (w *wsConn) WriteText(data []byte) error { return w.writeFrame(0x1, data) }

func (w *wsConn) Close() {
	w.writeControl(0x8, []byte{0x03, 0xE8}) // 1000
	w.markClosed()
	w.conn.Close()
}
