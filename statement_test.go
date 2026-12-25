// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2017 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"bytes"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"testing"
)

func TestStmtReadCachedColumns(t *testing.T) {
	for _, tc := range []struct {
		name string
		caps capabilityFlag
	}{
		{"EOF", 0},
		{"DeprecateEOF", clientDeprecateEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, mc := newRWMockConn(1)
			mc.extCapabilities = clientCacheMetadata
			mc.capabilities = tc.caps
			stmt := mysqlStmt{mc: mc, columns: []mysqlField{{name: "n", fieldType: fieldTypeTiny}}}

			seq := byte(1)
			if tc.caps&clientDeprecateEOF == 0 {
				conn.data = makePacket(seq, []byte{iEOF, 0, 0, 0, 0})
				seq++
			}
			row := []byte{0, 0, 42}
			conn.data = append(conn.data, makePacket(seq, row)...)
			conn.maxReads = 1

			if err := stmt.readColumns(1, false); err != nil {
				t.Fatal(err)
			}
			if len(stmt.columns) != 1 || stmt.columns[0].name != "n" {
				t.Fatalf("unexpected cached columns: %+v", stmt.columns)
			}
			got, err := mc.readPacket()
			if err != nil || !bytes.Equal(got, row) {
				t.Fatalf("first row = %x, %v; want %x", got, err, row)
			}
		})
	}
}

func TestStmtQueryLeadingOKMoreResults(t *testing.T) {
	okPacket := func(seq, affectedRows, insertID byte, status statusFlag) []byte {
		return makePacket(seq, []byte{iOK, affectedRows, insertID, byte(status), byte(status >> 8), 0, 0})
	}

	t.Run("result set after OK", func(t *testing.T) {
		conn, mc := newRWMockConn(0)
		mc.capabilities = clientDeprecateEOF
		stmt := mysqlStmt{mc: mc, id: 1}

		colDef := []byte{
			3, 'd', 'e', 'f', // catalog
			0,      // schema
			0,      // table
			0,      // org_table
			1, 'n', // name
			0,          // org_name
			0x0c,       // fixed fields length
			0x3f, 0x00, // charset (binary)
			1, 0, 0, 0, // length
			byte(fieldTypeTiny),
			0, 0, // flags
			0,    // decimals
			0, 0, // filler
		}
		var reply []byte
		reply = append(reply, okPacket(1, 0, 0, statusMoreResultsExists)...)
		reply = append(reply, makePacket(2, []byte{1})...)
		reply = append(reply, makePacket(3, colDef)...)
		reply = append(reply, makePacket(4, []byte{0x00, 0x00, 42})...)
		reply = append(reply, makePacket(5, []byte{iEOF, 0, 0, 0, 0, 0, 0})...)
		conn.queuedReplies = [][]byte{reply}

		rows, err := stmt.Query(nil)
		if err != nil {
			t.Fatalf("Query() error = %v", err)
		}
		defer rows.Close()

		cols := rows.Columns()
		if len(cols) != 1 || cols[0] != "n" {
			t.Fatalf("Columns() = %v, want [n]", cols)
		}
		dest := make([]driver.Value, 1)
		if err := rows.Next(dest); err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		if dest[0] != int64(42) {
			t.Fatalf("row[0] = %#v, want int64(42)", dest[0])
		}
		if err := rows.Next(dest); err != io.EOF {
			t.Fatalf("second Next() error = %v, want io.EOF", err)
		}
		if len(conn.data) != 0 || mc.buf.busy() {
			t.Fatalf("unread bytes left on connection: conn=%d buf=%d", len(conn.data), mc.buf.len())
		}
	})

	t.Run("trailing OK drained", func(t *testing.T) {
		conn, mc := newRWMockConn(0)
		mc.capabilities = clientDeprecateEOF
		stmt := mysqlStmt{mc: mc, id: 1}

		var reply []byte
		reply = append(reply, okPacket(1, 1, 2, statusMoreResultsExists)...)
		reply = append(reply, okPacket(2, 3, 7, 0)...)
		conn.queuedReplies = [][]byte{reply}

		rows, err := stmt.Query(nil)
		if err != nil {
			t.Fatalf("Query() error = %v", err)
		}
		defer rows.Close()

		if err := rows.Next(nil); err != io.EOF {
			t.Fatalf("Next() error = %v, want io.EOF", err)
		}
		if len(conn.data) != 0 || mc.buf.busy() {
			t.Fatalf("unread bytes left on connection: conn=%d buf=%d", len(conn.data), mc.buf.len())
		}
		affected, _ := mc.result.RowsAffected()
		insertID, _ := mc.result.LastInsertId()
		if affected != 3 || insertID != 7 {
			t.Fatalf("result = (affected=%d, insertID=%d), want (3, 7)", affected, insertID)
		}
	})

	t.Run("error after OK", func(t *testing.T) {
		conn, mc := newRWMockConn(0)
		mc.capabilities = clientDeprecateEOF
		stmt := mysqlStmt{mc: mc, id: 1}

		errPkt := []byte{iERR, 0x9a, 0x06, '#', '2', '2', '0', '0', '3', 'b', 'o', 'o', 'm'} // 1690
		var reply []byte
		reply = append(reply, okPacket(1, 0, 0, statusMoreResultsExists)...)
		reply = append(reply, makePacket(2, errPkt)...)
		conn.queuedReplies = [][]byte{reply}

		rows, err := stmt.query(nil)
		if rows != nil {
			t.Fatalf("query() rows = %v, want nil", rows)
		}
		var myErr *MySQLError
		if !errors.As(err, &myErr) || myErr.Number != 1690 {
			t.Fatalf("query() error = %v, want MySQL error 1690", err)
		}
		if mc.status&statusMoreResultsExists != 0 {
			t.Fatalf("statusMoreResultsExists still set after error: %v", mc.status)
		}
		if len(conn.data) != 0 || mc.buf.busy() {
			t.Fatalf("unread bytes left on connection: conn=%d buf=%d", len(conn.data), mc.buf.len())
		}
	})

	t.Run("single OK without more results", func(t *testing.T) {
		conn, mc := newRWMockConn(0)
		mc.capabilities = clientDeprecateEOF
		stmt := mysqlStmt{mc: mc, id: 1}
		conn.queuedReplies = [][]byte{okPacket(1, 1, 5, 0)}

		rows, err := stmt.Query(nil)
		if err != nil {
			t.Fatalf("Query() error = %v", err)
		}
		if rows.(*binaryRows).mc != nil {
			t.Fatalf("rows.mc = %v, want nil", rows.(*binaryRows).mc)
		}
		if err := rows.Next(nil); err != io.EOF {
			t.Fatalf("Next() error = %v, want io.EOF", err)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})
}

func TestConvertDerivedString(t *testing.T) {
	type derived string

	output, err := converter{}.ConvertValue(derived("value"))
	if err != nil {
		t.Fatal("Derived string type not convertible", err)
	}

	if output != "value" {
		t.Fatalf("Derived string type not converted, got %#v %T", output, output)
	}
}

func TestConvertDerivedByteSlice(t *testing.T) {
	type derived []uint8

	output, err := converter{}.ConvertValue(derived("value"))
	if err != nil {
		t.Fatal("Byte slice not convertible", err)
	}

	if !bytes.Equal(output.([]byte), []byte("value")) {
		t.Fatalf("Byte slice not converted, got %#v %T", output, output)
	}
}

func TestConvertDerivedUnsupportedSlice(t *testing.T) {
	type derived []int

	_, err := converter{}.ConvertValue(derived{1})
	if err == nil || err.Error() != "unsupported type mysql.derived, a slice of int" {
		t.Fatal("Unexpected error", err)
	}
}

func TestConvertDerivedBool(t *testing.T) {
	type derived bool

	output, err := converter{}.ConvertValue(derived(true))
	if err != nil {
		t.Fatal("Derived bool type not convertible", err)
	}

	if output != true {
		t.Fatalf("Derived bool type not converted, got %#v %T", output, output)
	}
}

func TestConvertPointer(t *testing.T) {
	str := "value"

	output, err := converter{}.ConvertValue(&str)
	if err != nil {
		t.Fatal("Pointer type not convertible", err)
	}

	if output != "value" {
		t.Fatalf("Pointer type not converted, got %#v %T", output, output)
	}
}

func TestConvertSignedIntegers(t *testing.T) {
	values := []any{
		int8(-42),
		int16(-42),
		int32(-42),
		int64(-42),
		int(-42),
	}

	for _, value := range values {
		output, err := converter{}.ConvertValue(value)
		if err != nil {
			t.Fatalf("%T type not convertible %s", value, err)
		}

		if output != int64(-42) {
			t.Fatalf("%T type not converted, got %#v %T", value, output, output)
		}
	}
}

type myUint64 struct {
	value uint64
}

func (u myUint64) Value() (driver.Value, error) {
	return u.value, nil
}

func TestConvertUnsignedIntegers(t *testing.T) {
	values := []any{
		uint8(42),
		uint16(42),
		uint32(42),
		uint64(42),
		uint(42),
		myUint64{uint64(42)},
	}

	for _, value := range values {
		output, err := converter{}.ConvertValue(value)
		if err != nil {
			t.Fatalf("%T type not convertible %s", value, err)
		}

		if output != uint64(42) {
			t.Fatalf("%T type not converted, got %#v %T", value, output, output)
		}
	}

	output, err := converter{}.ConvertValue(^uint64(0))
	if err != nil {
		t.Fatal("uint64 high-bit not convertible", err)
	}

	if output != ^uint64(0) {
		t.Fatalf("uint64 high-bit converted, got %#v %T", output, output)
	}
}

func TestConvertJSON(t *testing.T) {
	raw := json.RawMessage("{}")

	out, err := converter{}.ConvertValue(raw)

	if err != nil {
		t.Fatal("json.RawMessage was failed in convert", err)
	}

	if _, ok := out.(json.RawMessage); !ok {
		t.Fatalf("json.RawMessage converted, got %#v %T", out, out)
	}
}
