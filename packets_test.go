// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2016 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

var (
	errConnClosed        = errors.New("connection is closed")
	errConnTooManyReads  = errors.New("too many reads")
	errConnTooManyWrites = errors.New("too many writes")
)

// struct to mock a net.Conn for testing purposes
type mockConn struct {
	laddr         net.Addr
	raddr         net.Addr
	data          []byte
	written       []byte
	queuedReplies [][]byte
	closed        bool
	read          int
	reads         int
	writes        int
	maxReads      int
	maxWrites     int
	writeErrors   map[int]error
}

func (m *mockConn) Read(b []byte) (n int, err error) {
	if m.closed {
		return 0, errConnClosed
	}

	m.reads++
	if m.maxReads > 0 && m.reads > m.maxReads {
		return 0, errConnTooManyReads
	}

	n = copy(b, m.data)
	m.read += n
	m.data = m.data[n:]
	return
}
func (m *mockConn) Write(b []byte) (n int, err error) {
	if m.closed {
		return 0, errConnClosed
	}

	m.writes++
	if err := m.writeErrors[m.writes]; err != nil {
		return 0, err
	}
	if m.maxWrites > 0 && m.writes > m.maxWrites {
		return 0, errConnTooManyWrites
	}

	n = len(b)
	m.written = append(m.written, b...)

	if n > 0 && len(m.queuedReplies) > 0 {
		m.data = m.queuedReplies[0]
		m.queuedReplies = m.queuedReplies[1:]
	}
	return
}
func (m *mockConn) Close() error {
	m.closed = true
	return nil
}
func (m *mockConn) LocalAddr() net.Addr {
	return m.laddr
}
func (m *mockConn) RemoteAddr() net.Addr {
	return m.raddr
}
func (m *mockConn) SetDeadline(t time.Time) error {
	return nil
}
func (m *mockConn) SetReadDeadline(t time.Time) error {
	return nil
}
func (m *mockConn) SetWriteDeadline(t time.Time) error {
	return nil
}

// make sure mockConn implements the net.Conn interface
var _ net.Conn = new(mockConn)

func newRWMockConn(sequence uint8) (*mockConn, *mysqlConn) {
	conn := new(mockConn)
	cfg := NewConfig()
	if err := cfg.normalize(); err != nil {
		panic(err)
	}
	mc := &mysqlConn{
		buf:              newBuffer(),
		cfg:              cfg,
		netConn:          conn,
		closech:          make(chan struct{}),
		maxAllowedPacket: defaultMaxAllowedPacket,
		sequence:         sequence,
	}
	return conn, mc
}

func TestWriteExecutePacketValidatesArgsBeforeWriting(t *testing.T) {
	conn, mc := newRWMockConn(42)
	mc.maxAllowedPacket = 128
	stmt := mysqlStmt{mc: mc, id: 1, paramCount: 2}

	err := stmt.writeExecutePacket([]driver.Value{
		bytes.Repeat([]byte{'a'}, 64), // 64 'a' bytes, large enough to use long data.
		time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC),
	})
	if err == nil {
		t.Fatal("expected invalid time error")
	}
	if got, want := err.Error(), "year is not in the range [1, 9999]: 10000"; got != want {
		t.Fatalf("unexpected error: got %q, want %q", got, want)
	}
	if conn.writes != 0 {
		t.Fatalf("unexpected writes before all arguments were validated: %d", conn.writes)
	}
	if mc.sequence != 42 {
		t.Fatalf("packet sequence changed before all arguments were validated: got %d, want 42", mc.sequence)
	}
}

func TestWriteExecutePacketValidatesSizeBeforeWriting(t *testing.T) {
	conn, mc := newRWMockConn(42)
	mc.maxAllowedPacket = 16
	stmt := mysqlStmt{mc: mc, id: 1, paramCount: 2}

	err := stmt.writeExecutePacket([]driver.Value{
		bytes.Repeat([]byte{'a'}, 64), // 64 'a' bytes, large enough to use long data.
		int64(1),
	})
	if err != ErrPktTooLarge {
		t.Fatalf("unexpected error: got %v, want %v", err, ErrPktTooLarge)
	}
	if conn.writes != 0 {
		t.Fatalf("unexpected writes before packet size was validated: %d", conn.writes)
	}
	if mc.sequence != 42 {
		t.Fatalf("packet sequence changed before packet size was validated: got %d, want 42", mc.sequence)
	}
}

func TestWriteExecutePacketSendsLongDataBeforeExecute(t *testing.T) {
	conn, mc := newRWMockConn(42)
	mc.maxAllowedPacket = 128
	stmt := mysqlStmt{mc: mc, id: 1, paramCount: 2}

	err := stmt.writeExecutePacket([]driver.Value{
		bytes.Repeat([]byte{'a'}, 64),         // 64 'a' bytes as a []byte long-data parameter.
		string(bytes.Repeat([]byte{'b'}, 64)), // 64 'b' bytes as a string long-data parameter.
	})
	if err != nil {
		t.Fatal(err)
	}

	var commands []byte
	for written := conn.written; len(written) > 0; {
		packetLen := 4 + getUint24(written)
		if packetLen > len(written) {
			t.Fatalf("invalid packet length: got %d, remaining bytes %d", packetLen, len(written))
		}
		commands = append(commands, written[4]) // The command is the first byte after the packet header.
		written = written[packetLen:]
	}
	if want := []byte{comStmtSendLongData, comStmtSendLongData, comStmtExecute}; !bytes.Equal(commands, want) {
		t.Fatalf("unexpected command order: got %v, want %v", commands, want)
	}
}

func TestWriteExecutePacketResetsStmtAfterLongDataError(t *testing.T) {
	conn, mc := newRWMockConn(42)
	mc.maxAllowedPacket = 128
	stmt := mysqlStmt{mc: mc, id: 1, paramCount: 2}
	conn.writeErrors = map[int]error{2: errors.New("long data write failed")}
	conn.queuedReplies = [][]byte{{
		0x07, 0x00, 0x00, 0x01, // Packet header: 7-byte payload, sequence 1.
		iOK,        // OK packet header.
		0x00,       // Zero affected rows.
		0x00,       // Zero last insert ID.
		0x02, 0x00, // SERVER_STATUS_AUTOCOMMIT.
		0x00, 0x00, // Zero warnings.
	}}

	err := stmt.writeExecutePacket([]driver.Value{
		bytes.Repeat([]byte{'a'}, 64), // 64 'a' bytes sent successfully as long data.
		bytes.Repeat([]byte{'b'}, 64), // 64 'b' bytes whose long-data write fails.
	})
	if err != errBadConnNoWrite {
		t.Fatalf("unexpected error: got %v, want %v", err, errBadConnNoWrite)
	}

	var commands []byte
	for written := conn.written; len(written) > 0; {
		packetLen := 4 + getUint24(written)
		if packetLen > len(written) {
			t.Fatalf("invalid packet length: got %d, remaining bytes %d", packetLen, len(written))
		}
		commands = append(commands, written[4]) // The command is the first byte after the packet header.
		written = written[packetLen:]
	}
	if want := []byte{comStmtSendLongData, comStmtReset}; !bytes.Equal(commands, want) {
		t.Fatalf("unexpected command order: got %v, want %v", commands, want)
	}
	if len(conn.data) != 0 {
		t.Fatal("COM_STMT_RESET response was not consumed")
	}
}

func TestReadPacketSingleByte(t *testing.T) {
	conn := new(mockConn)
	mc := &mysqlConn{
		netConn: conn,
		buf:     newBuffer(),
		cfg:     NewConfig(),
	}

	conn.data = []byte{0x01, 0x00, 0x00, 0x00, 0xff}
	conn.maxReads = 1
	packet, err := mc.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if len(packet) != 1 {
		t.Fatalf("unexpected packet length: expected %d, got %d", 1, len(packet))
	}
	if packet[0] != 0xff {
		t.Fatalf("unexpected packet content: expected %x, got %x", 0xff, packet[0])
	}
}

func TestReadPacketWrongSequenceID(t *testing.T) {
	for _, testCase := range []struct {
		ClientSequenceID byte
		ServerSequenceID byte
		ExpectedErr      error
	}{
		{
			ClientSequenceID: 1,
			ServerSequenceID: 0,
			ExpectedErr:      ErrPktSync,
		},
		{
			ClientSequenceID: 0,
			ServerSequenceID: 0x42,
			ExpectedErr:      ErrPktSync,
		},
	} {
		conn, mc := newRWMockConn(testCase.ClientSequenceID)

		conn.data = []byte{0x01, 0x00, 0x00, testCase.ServerSequenceID, 0x22}
		_, err := mc.readPacket()
		if err != testCase.ExpectedErr {
			t.Errorf("expected %v, got %v", testCase.ExpectedErr, err)
		}

		// connection should not be returned to the pool in this state
		if mc.IsValid() {
			t.Errorf("expected IsValid() to be false")
		}
	}
}

func TestReadPacketSplit(t *testing.T) {
	conn := new(mockConn)
	mc := &mysqlConn{
		netConn: conn,
		buf:     newBuffer(),
		cfg:     NewConfig(),
	}

	data := make([]byte, maxPacketSize*2+4*3)
	const pkt2ofs = maxPacketSize + 4
	const pkt3ofs = 2 * (maxPacketSize + 4)

	// case 1: payload has length maxPacketSize
	data = data[:pkt2ofs+4]

	// 1st packet has maxPacketSize length and sequence id 0
	// ff ff ff 00 ...
	data[0] = 0xff
	data[1] = 0xff
	data[2] = 0xff

	// mark the payload start and end of 1st packet so that we can check if the
	// content was correctly appended
	data[4] = 0x11
	data[maxPacketSize+3] = 0x22

	// 2nd packet has payload length 0 and sequence id 1
	// 00 00 00 01
	data[pkt2ofs+3] = 0x01

	conn.data = data
	conn.maxReads = 3
	packet, err := mc.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if len(packet) != maxPacketSize {
		t.Fatalf("unexpected packet length: expected %d, got %d", maxPacketSize, len(packet))
	}
	if packet[0] != 0x11 {
		t.Fatalf("unexpected payload start: expected %x, got %x", 0x11, packet[0])
	}
	if packet[maxPacketSize-1] != 0x22 {
		t.Fatalf("unexpected payload end: expected %x, got %x", 0x22, packet[maxPacketSize-1])
	}

	// case 2: payload has length which is a multiple of maxPacketSize
	data = data[:cap(data)]

	// 2nd packet now has maxPacketSize length
	data[pkt2ofs] = 0xff
	data[pkt2ofs+1] = 0xff
	data[pkt2ofs+2] = 0xff

	// mark the payload start and end of the 2nd packet
	data[pkt2ofs+4] = 0x33
	data[pkt2ofs+maxPacketSize+3] = 0x44

	// 3rd packet has payload length 0 and sequence id 2
	// 00 00 00 02
	data[pkt3ofs+3] = 0x02

	conn.data = data
	conn.reads = 0
	conn.maxReads = 5
	mc.sequence = 0
	packet, err = mc.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if len(packet) != 2*maxPacketSize {
		t.Fatalf("unexpected packet length: expected %d, got %d", 2*maxPacketSize, len(packet))
	}
	if packet[0] != 0x11 {
		t.Fatalf("unexpected payload start: expected %x, got %x", 0x11, packet[0])
	}
	if packet[2*maxPacketSize-1] != 0x44 {
		t.Fatalf("unexpected payload end: expected %x, got %x", 0x44, packet[2*maxPacketSize-1])
	}

	// case 3: payload has a length larger maxPacketSize, which is not an exact
	// multiple of it
	data = data[:pkt2ofs+4+42]
	data[pkt2ofs] = 0x2a
	data[pkt2ofs+1] = 0x00
	data[pkt2ofs+2] = 0x00
	data[pkt2ofs+4+41] = 0x44

	conn.data = data
	conn.reads = 0
	conn.maxReads = 4
	mc.sequence = 0
	packet, err = mc.readPacket()
	if err != nil {
		t.Fatal(err)
	}
	if len(packet) != maxPacketSize+42 {
		t.Fatalf("unexpected packet length: expected %d, got %d", maxPacketSize+42, len(packet))
	}
	if packet[0] != 0x11 {
		t.Fatalf("unexpected payload start: expected %x, got %x", 0x11, packet[0])
	}
	if packet[maxPacketSize+41] != 0x44 {
		t.Fatalf("unexpected payload end: expected %x, got %x", 0x44, packet[maxPacketSize+41])
	}
}

func TestReadPacketFail(t *testing.T) {
	conn := new(mockConn)
	mc := &mysqlConn{
		netConn: conn,
		buf:     newBuffer(),
		closech: make(chan struct{}),
		cfg:     NewConfig(),
	}

	// illegal empty (stand-alone) packet
	conn.data = []byte{0x00, 0x00, 0x00, 0x00}
	conn.maxReads = 1
	_, err := mc.readPacket()
	if err != ErrInvalidConn {
		t.Errorf("expected ErrInvalidConn, got %v", err)
	}

	// reset
	conn.reads = 0
	mc.sequence = 0
	mc.buf = newBuffer()

	// fail to read header
	conn.closed = true
	_, err = mc.readPacket()
	if err != ErrInvalidConn {
		t.Errorf("expected ErrInvalidConn, got %v", err)
	}

	// reset
	conn.closed = false
	conn.reads = 0
	mc.sequence = 0
	mc.buf = newBuffer()

	// fail to read body
	conn.maxReads = 1
	_, err = mc.readPacket()
	if err != ErrInvalidConn {
		t.Errorf("expected ErrInvalidConn, got %v", err)
	}
}

// https://github.com/go-sql-driver/mysql/pull/801
// not-NUL terminated plugin_name in init packet
func TestRegression801(t *testing.T) {
	conn := new(mockConn)
	mc := &mysqlConn{
		netConn:  conn,
		buf:      newBuffer(),
		cfg:      new(Config),
		sequence: 42,
		closech:  make(chan struct{}),
	}

	conn.data = []byte{72, 0, 0, 42, 10, 53, 46, 53, 46, 56, 0, 165, 0, 0, 0,
		60, 70, 63, 58, 68, 104, 34, 97, 0, 223, 247, 33, 2, 0, 15, 128, 21, 0,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 98, 120, 114, 47, 85, 75, 109, 99, 51, 77,
		50, 64, 0, 109, 121, 115, 113, 108, 95, 110, 97, 116, 105, 118, 101, 95,
		112, 97, 115, 115, 119, 111, 114, 100}
	conn.maxReads = 1

	authData, serverCapabilities, serverExtendedCapabilities, pluginName, err := mc.readHandshakePacket()
	if err != nil {
		t.Fatalf("got error: %v", err)
	}

	if serverCapabilities != 2148530143 {
		t.Fatalf("expected serverCapabilities to be 2148530143, got %v", serverCapabilities)
	}

	if serverExtendedCapabilities != 0 {
		t.Fatalf("expected serverExtendedCapabilities to be 0, got %v", serverExtendedCapabilities)
	}

	if pluginName != "mysql_native_password" {
		t.Errorf("expected plugin name 'mysql_native_password', got '%s'", pluginName)
	}

	expectedAuthData := []byte{60, 70, 63, 58, 68, 104, 34, 97, 98, 120, 114,
		47, 85, 75, 109, 99, 51, 77, 50, 64}
	if !bytes.Equal(authData, expectedAuthData) {
		t.Errorf("expected authData '%v', got '%v'", expectedAuthData, authData)
	}
}

// ColumnDefinition41 carries a two-byte collation ID, unlike the handshake.
func TestReadColumnsCollation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		collation    uint16
		databaseType string
	}{
		{"binary", 63, "VARBINARY"},
		{"utf8mb4_bg_0900_as_cs", 319, "VARCHAR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, mc := newRWMockConn(0)
			column := []byte{3, 'd', 'e', 'f', 0, 0, 0, 1, 'v', 0, 12,
				byte(tc.collation), byte(tc.collation >> 8), 16, 0, 0, 0,
				byte(fieldTypeVarString), byte(flagNotNULL), 0, 0, 0, 0}
			conn.data = append([]byte{byte(len(column)), 0, 0, 0}, column...)
			conn.data = append(conn.data, 5, 0, 0, 1, 0xfe, 0, 0, 2, 0)
			columns, err := mc.readColumns(1, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := uint16(columns[0].charSet); got != tc.collation {
				t.Errorf("collation = %d; want %d", got, tc.collation)
			}
			if got := columns[0].typeDatabaseName(); got != tc.databaseType {
				t.Errorf("DatabaseTypeName = %s; want %s", got, tc.databaseType)
			}
		})
	}
}

// The handshake carries a one-byte collation ID. With a charset, a collation
// missing from the collations map is set later by SET NAMES ... COLLATE.
func TestHandshakeCollation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		charsets  []string
		collation string
		want      byte
		wantErr   bool
	}{
		{name: "default", want: defaultCollationID},
		{name: "known", collation: "utf8mb4_unicode_ci", want: 224},
		{name: "known with charset", charsets: []string{"utf8mb4"}, collation: "utf8mb4_unicode_ci", want: 224},
		{name: "unknown with charset", charsets: []string{"utf8mb4"}, collation: "utf8mb4_0900_as_ci", want: defaultCollationID},
		{name: "unknown", collation: "utf8mb4_0900_as_ci", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, mc := newRWMockConn(1)
			mc.cfg.charsets = tc.charsets
			mc.cfg.Collation = tc.collation
			err := mc.writeHandshakeResponsePacket(nil, defaultAuthPlugin)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected an error for collation %q", tc.collation)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := conn.written[12]; got != tc.want {
				t.Errorf("collation ID = %d; want %d", got, tc.want)
			}
		})
	}
}

func testHandshakePacket() []byte {
	// A well-formed protocol 10 handshake with MySQL 8.0 style layout.
	full := []byte{10}
	full = append(full, "8.0.0\x00"...)
	full = append(full, 1, 0, 0, 0)
	full = append(full, "abcdefgh"...)
	full = append(full, 0)
	full = append(full, 0xff, 0xff)
	full = append(full, 45, 2, 0)
	full = append(full, 0xff, 0xff)
	full = append(full, 21, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	full = append(full, "ijklmnopqrst\x00"...)
	full = append(full, "mysql_native_password\x00"...)
	return full
}

// A truncated initial handshake packet must result in ErrMalformPkt
// instead of a panic.
func TestReadHandshakePacketTruncated(t *testing.T) {
	full := testHandshakePacket()

	readFull := func(payload []byte) ([]byte, capabilityFlag, extendedCapabilityFlag, string, error) {
		conn, mc := newRWMockConn(0)
		conn.data = makePacket(0, payload)
		return mc.readHandshakePacket()
	}
	read := func(payload []byte) error {
		_, _, _, _, err := readFull(payload)
		return err
	}

	authData, capabilities, extendedCapabilities, plugin, err := readFull(full)
	if err != nil {
		t.Fatalf("complete handshake: unexpected error: %v", err)
	}
	if string(authData) != "abcdefghijklmnopqrst" {
		t.Errorf("complete handshake: got cipher %q, want %q", authData, "abcdefghijklmnopqrst")
	}
	if plugin != "mysql_native_password" {
		t.Errorf("complete handshake: got plugin %q, want %q", plugin, "mysql_native_password")
	}
	if capabilities != 0xffffffff || extendedCapabilities != 0 {
		t.Errorf("complete handshake: unexpected capabilities %x / %x", capabilities, extendedCapabilities)
	}

	// Every strict prefix that is cut inside the mandatory fields must be
	// rejected. Prefixes ending right after the lower capability flags are
	// valid (old style handshake), and so are those that only miss the
	// trailing plugin name.
	minValid := 1 + len("8.0.0\x00") + 4 + 8 + 1 + 2
	minExtended := minValid + 3 + 2 + 7 + 4 + 12
	mariaDB := bytes.Clone(full)
	mariaDB[minValid-2] &^= byte(clientMySQL)
	binary.LittleEndian.PutUint32(mariaDB[minValid+12:minValid+16], uint32(clientCacheMetadata))
	for name, payload := range map[string][]byte{"MySQL": full, "MariaDB": mariaDB} {
		t.Run(name, func(t *testing.T) {
			for n := 1; n <= len(payload); n++ {
				err := read(payload[:n])
				switch {
				case n < minValid, n > minValid && n < minExtended:
					if err != ErrMalformPkt {
						t.Errorf("prefix of %d bytes: got %v, want ErrMalformPkt", n, err)
					}
				default:
					if err != nil {
						t.Errorf("prefix of %d bytes: unexpected error: %v", n, err)
					}
				}
			}
		})
	}
	authData, capabilities, extendedCapabilities, plugin, err = readFull(full[:minValid])
	if err != nil || string(authData) != "abcdefgh" || capabilities != 0xffff || extendedCapabilities != 0 || plugin != "" {
		t.Errorf("old-style handshake: got %q, %x, %x, %q, %v", authData, capabilities, extendedCapabilities, plugin, err)
	}
	authData, capabilities, extendedCapabilities, plugin, err = readFull(mariaDB)
	if err != nil || string(authData) != "abcdefghijklmnopqrst" || capabilities != 0xffffffff&^clientMySQL || extendedCapabilities != clientCacheMetadata || plugin != "mysql_native_password" {
		t.Errorf("MariaDB handshake: got %q, %x, %x, %q, %v", authData, capabilities, extendedCapabilities, plugin, err)
	}

	// Protocol version followed by NUL only.
	if err := read([]byte{10, 0}); err != ErrMalformPkt {
		t.Errorf("got %v, want ErrMalformPkt", err)
	}
	// No NUL terminator after the server version.
	if err := read([]byte{10, 'a', 'b'}); err != ErrMalformPkt {
		t.Errorf("got %v, want ErrMalformPkt", err)
	}
}

func TestReadLengthEncodedIntegerTruncated(t *testing.T) {
	// A truncated length prefix is reported with n == 0.
	for _, b := range [][]byte{
		{0xfc}, {0xfc, 1},
		{0xfd}, {0xfd, 1, 2},
		{0xfe}, {0xfe, 1, 2, 3, 4, 5, 6, 7},
	} {
		if _, _, n := readLengthEncodedInteger(b); n != 0 {
			t.Errorf("readLengthEncodedInteger(%x): n = %d, want 0", b, n)
		}
		if _, _, _, err := readLengthEncodedString(b); err == nil {
			t.Errorf("readLengthEncodedString(%x): no error", b)
		}
		if _, err := skipLengthEncodedString(b); err == nil {
			t.Errorf("skipLengthEncodedString(%x): no error", b)
		}
	}
	for _, fn := range []func([]byte) error{
		func(b []byte) error { _, _, _, err := readLengthEncodedString(b); return err },
		func(b []byte) error { _, err := skipLengthEncodedString(b); return err },
	} {
		if err := fn(nil); err == nil {
			t.Error("empty input: no error")
		}
	}
	for b, want := range map[string]struct {
		v uint64
		n int
	}{
		"\xfc\x01\x02":                         {0x0201, 3},
		"\xfd\x01\x02\x03":                     {0x030201, 4},
		"\xfe\x01\x02\x03\x04\x05\x06\x07\x08": {0x0807060504030201, 9},
	} {
		if v, _, n := readLengthEncodedInteger([]byte(b)); v != want.v || n != want.n {
			t.Errorf("readLengthEncodedInteger(%x) = %d, %d; want %d, %d", b, v, n, want.v, want.n)
		}
	}
}

// Malformed packets from the server must produce ErrMalformPkt, not a panic.
func TestMalformedServerPackets(t *testing.T) {
	newConn := func(payload []byte) *mysqlConn {
		conn, mc := newRWMockConn(0)
		conn.data = makePacket(0, payload)
		conn.maxReads = 1
		return mc
	}

	tests := []struct {
		name string
		run  func(payload []byte) error
		pkts [][]byte
	}{
		{"OK packet", func(p []byte) error {
			mc := newConn(p)
			data, err := mc.readPacket()
			if err != nil {
				return err
			}
			return mc.resultUnchanged().handleOkPacket(data)
		}, [][]byte{
			{iOK},
			{iOK, 0xfc},
			{iOK, 0x00},
			{iOK, 0x00, 0x00},
			{iOK, 0x00, 0x00, 0x02},
		}},
		{"result set header", func(p []byte) error {
			mc := newConn(p)
			mc.extCapabilities |= clientCacheMetadata
			_, _, err := mc.resultUnchanged().readResultSetHeaderPacket()
			return err
		}, [][]byte{
			{0xfc},
			{0xfe, 1, 2},
			{0x01}, // column count without the metadata flag byte
		}},
		{"prepare result", func(p []byte) error {
			mc := newConn(p)
			_, err := (&mysqlStmt{mc: mc}).readPrepareResultPacket()
			return err
		}, [][]byte{
			{iOK},
			{iOK, 1, 0, 0, 0, 1, 0, 1},
		}},
		{"column definition", func(p []byte) error {
			mc := newConn(p)
			_, err := mc.readColumns(1, nil)
			return err
		}, [][]byte{
			{0xfc},             // truncated length prefix in the catalog
			{0x00},             // catalog consumed, nothing left for the schema
			{0, 0, 0xfd},       // truncated length prefix in the table
			{0, 0, 0, 0, 0, 0}, // empty catalog, schema, table, org_table, name, org_name; nothing after
			{0, 0, 0, 0, 0, 0, 0, 0, 0},
		}},
		{"skip rows (EOF)", func(p []byte) error {
			mc := newConn(p)
			return mc.skipRows()
		}, [][]byte{
			{iEOF},
			{iEOF, 0, 0},
		}},
		{"skip rows (OK with EOF header)", func(p []byte) error {
			mc := newConn(p)
			mc.capabilities |= clientDeprecateEOF
			return mc.skipRows()
		}, [][]byte{
			{iEOF},
			{iEOF, 0xfc},
			{iEOF, 0, 0},
			{iEOF, 0, 0, 0},
		}},
	}
	for _, tt := range tests {
		for _, p := range tt.pkts {
			t.Run(fmt.Sprintf("%s/%x", tt.name, p), func(t *testing.T) {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("panic: %v", r)
					}
				}()
				if err := tt.run(p); !errors.Is(err, ErrMalformPkt) {
					t.Fatalf("got %v, want ErrMalformPkt", err)
				}
			})
		}
	}
}

// brokenPipeConn accepts okWrites writes, then fails the next one, as a socket
// does when the server closes the connection while a command is being sent.
// The failing write sends half of its bytes if partial is set, none otherwise.
// Reads return pending, then io.EOF.
type brokenPipeConn struct {
	*mockConn
	pending  []byte
	okWrites int
	partial  bool
}

func (c *brokenPipeConn) Write(b []byte) (int, error) {
	if c.okWrites > 0 {
		c.okWrites--
		return len(b), nil
	}
	if c.partial {
		return len(b) / 2, syscall.EPIPE
	}
	return 0, syscall.EPIPE
}

func (c *brokenPipeConn) Read(b []byte) (int, error) {
	if len(c.pending) == 0 {
		return 0, io.EOF
	}
	n := copy(b, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

// A write that fails after part of the command was sent returns the error
// packet the server sent before closing the connection, if there is one, and
// the write error otherwise. The connection is closed either way.
func TestWritePacketPendingError(t *testing.T) {
	// ERR 1153 (08S01) Got a packet bigger than 'max_allowed_packet' bytes
	errPacket := append([]byte{0x3a, 0x00, 0x00, 0x01, 0xff, 0x81, 0x04, '#', '0', '8', 'S', '0', '1'},
		"Got a packet bigger than 'max_allowed_packet' bytes"...)
	isServerErr := func(err error) bool {
		var me *MySQLError
		return errors.As(err, &me) && me.Number == 1153 && string(me.SQLState[:]) == "08S01"
	}
	isWriteErr := func(err error) bool { return errors.Is(err, syscall.EPIPE) }

	for _, write := range []struct {
		name     string
		query    string
		okWrites int
		partial  bool
	}{{
		name:    "first packet partially sent",
		query:   "INSERT INTO t VALUES ('" + strings.Repeat("a", 4096) + "')",
		partial: true,
	}, {
		// The first 16 MiB packet is sent, the next one is not sent at all.
		name:     "later packet not sent",
		query:    "INSERT INTO t VALUES ('" + strings.Repeat("a", maxPacketSize) + "')",
		okWrites: 1,
	}} {
		for _, compress := range []bool{false, true} {
			for _, tc := range []struct {
				name    string
				pending []byte
				want    func(error) bool
			}{
				{"server error", errPacket, isServerErr},
				{"no server error", nil, isWriteErr},
			} {
				t.Run(fmt.Sprintf("%s/compress=%t/%s", write.name, compress, tc.name), func(t *testing.T) {
					pending := tc.pending
					if compress && pending != nil {
						// uncompressed payload in a compressed packet
						pending = append([]byte{byte(len(pending)), 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, pending...)
					}
					conn := &brokenPipeConn{
						mockConn: new(mockConn),
						pending:  pending,
						okWrites: write.okWrites,
						partial:  write.partial,
					}
					mc := &mysqlConn{
						buf:              newBuffer(),
						cfg:              NewConfig(),
						netConn:          conn,
						closech:          make(chan struct{}),
						maxAllowedPacket: defaultMaxAllowedPacket,
						compress:         compress,
					}
					if compress {
						mc.compIO = newCompIO(mc)
					}
					err := mc.writeCommandPacketStr(comQuery, write.query)
					if !tc.want(err) {
						t.Fatalf("writeCommandPacketStr = %v", err)
					}
					if mc.IsValid() {
						t.Error("connection is still valid")
					}
				})
			}
		}
	}
}

// An error in SQLSTATE class 08 (connection exception) closes the connection,
// so database/sql does not reuse it, and is returned as the server sent it.
// Other errors, and 1047 (ER_UNKNOWN_COM_ERROR, class 08 but the server keeps
// the connection), leave it open.
func TestHandleErrorPacketConnectionException(t *testing.T) {
	for _, tc := range []struct {
		number uint16
		state  string
		closed bool
	}{
		{1153, "08S01", true},
		{1040, "08004", true},
		{1047, "08S01", false},
		{1062, "23000", false},
	} {
		t.Run(fmt.Sprint(tc.number), func(t *testing.T) {
			conn, mc := newRWMockConn(0)
			body := append([]byte{0xff, byte(tc.number), byte(tc.number >> 8), '#'}, tc.state+"server error"...)
			conn.data = append([]byte{byte(len(body)), 0x00, 0x00, 0x01}, body...)
			err := mc.exec("SELECT 1")
			var me *MySQLError
			if !errors.As(err, &me) || me.Number != tc.number || string(me.SQLState[:]) != tc.state {
				t.Fatalf("exec = %v, want error %d (%s)", err, tc.number, tc.state)
			}
			if closed := !mc.IsValid(); closed != tc.closed {
				t.Errorf("connection closed = %t, want %t", closed, tc.closed)
			}
		})
	}
}

func TestReadPacketRejectsOversizedPacket(t *testing.T) {
	conn, mc := newRWMockConn(0)
	mc.maxAllowedPacket = 32

	// A single fragment whose declared length exceeds maxAllowedPacket. The
	// header alone is enough to reject it, so none of the 64 payload bytes are
	// buffered even though the peer sends them.
	conn.data = append([]byte{0x40, 0x00, 0x00, 0x00}, make([]byte, 64)...)
	_, err := mc.readPacket()
	if !errors.Is(err, ErrPktTooLarge) {
		t.Fatalf("expected ErrPktTooLarge, got %v", err)
	}
	if mc.IsValid() {
		t.Errorf("expected connection to be closed after an oversized packet")
	}
}

func TestReadPacketRejectsOversizedReassembly(t *testing.T) {
	conn, mc := newRWMockConn(0)
	mc.maxAllowedPacket = maxPacketSize + 8

	// The first fragment is a full protocol packet, so the second one pushes
	// the reassembled message over the limit.
	data := make([]byte, maxPacketSize+4+4+16)
	data[0], data[1], data[2] = 0xff, 0xff, 0xff
	// Second fragment: 16-byte payload, sequence 1.
	data[maxPacketSize+4], data[maxPacketSize+5], data[maxPacketSize+6] = 0x10, 0x00, 0x00
	data[maxPacketSize+7] = 0x01
	conn.data = data

	_, err := mc.readPacket()
	if !errors.Is(err, ErrPktTooLarge) {
		t.Fatalf("expected ErrPktTooLarge, got %v", err)
	}
	if mc.IsValid() {
		t.Errorf("expected connection to be closed after an oversized packet")
	}
}

func TestReadPacketAllowsSplitWithinLimit(t *testing.T) {
	conn, mc := newRWMockConn(0)
	mc.maxAllowedPacket = 2*maxPacketSize + 16

	data := make([]byte, maxPacketSize+4+4)
	data[0], data[1], data[2] = 0xff, 0xff, 0xff
	data[4] = 0x11
	// Terminating empty fragment, sequence 1.
	data[maxPacketSize+4], data[maxPacketSize+5], data[maxPacketSize+6] = 0x00, 0x00, 0x00
	data[maxPacketSize+7] = 0x01
	conn.data = data
	conn.maxReads = 3

	packet, err := mc.readPacket()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(packet) != maxPacketSize {
		t.Fatalf("unexpected packet length: expected %d, got %d", maxPacketSize, len(packet))
	}
}

func TestReadPacketUsesServerLimitWhenDerived(t *testing.T) {
	// When maxAllowedPacket=0 the connector stores the server's
	// max_allowed_packet minus one in maxAllowedPacket, because the server
	// counts the header against the limit for the send path. For received
	// packets the server value itself is the limit, so a row of exactly that
	// size is legal and must not be rejected.
	for _, tc := range []struct {
		payload int
		wantErr bool
	}{
		{payload: 64},
		{payload: 65, wantErr: true},
	} {
		conn, mc := newRWMockConn(0)
		mc.maxAllowedPacket = 63
		mc.maxRecvPacket = 64

		data := make([]byte, 4+tc.payload)
		putUint24(data[:3], tc.payload)
		conn.data = data
		conn.maxReads = 2

		pkt, err := mc.readPacket()
		if tc.wantErr {
			if !errors.Is(err, ErrPktTooLarge) {
				t.Fatalf("payload %d: expected ErrPktTooLarge, got %v", tc.payload, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("payload %d: unexpected error: %v", tc.payload, err)
		}
		if len(pkt) != tc.payload {
			t.Fatalf("payload %d: got packet of %d bytes", tc.payload, len(pkt))
		}
	}
}
