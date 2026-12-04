// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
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
	"math"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func rowsTestPacket(bp bool, columns []mysqlField, payload []byte, parseTime bool) (driver.Rows, *mockConn, *mysqlConn) {
	conn, mc := newRWMockConn(0)
	mc.parseTime = parseTime
	conn.data = append([]byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), 0}, payload...)
	rows := mysqlRows{mc: mc, rs: resultSet{columns: columns}}
	if bp {
		return &binaryRows{rows}, conn, mc
	}
	return &textRows{rows}, conn, mc
}

// These expectations are independent of either scanning path. Both protocols
// return int64 for unsigned BIGINTs within range and []byte otherwise.
func TestRowsDecodedValues(t *testing.T) {
	date := time.Date(2026, 9, 30, 0, 0, 0, 0, time.UTC)
	columns := []struct {
		field        mysqlField
		text, binary []byte
		textValue    driver.Value
		binaryValue  driver.Value
	}{
		{mysqlField{fieldType: fieldTypeTiny, length: 1}, []byte("-2"), []byte{254}, true, true},
		{mysqlField{fieldType: fieldTypeTiny, length: 2}, []byte("-2"), []byte{254}, int64(-2), int64(-2)},
		{mysqlField{fieldType: fieldTypeTiny, flags: flagUnsigned, length: 1}, []byte("254"), []byte{254}, int64(254), int64(254)},
		{mysqlField{fieldType: fieldTypeString}, nil, nil, nil, nil},
		{mysqlField{fieldType: fieldTypeShort}, []byte("-32768"), []byte{0, 128}, int64(-32768), int64(-32768)},
		{mysqlField{fieldType: fieldTypeYear}, []byte("2026"), []byte{0xea, 7}, int64(2026), int64(2026)},
		{mysqlField{fieldType: fieldTypeLong, flags: flagUnsigned}, []byte("4294967295"), []byte{255, 255, 255, 255}, int64(4294967295), int64(4294967295)},
		{mysqlField{fieldType: fieldTypeInt24}, []byte("-42"), binary.LittleEndian.AppendUint32(nil, 0xffffffd6), int64(-42), int64(-42)},
		{mysqlField{fieldType: fieldTypeLongLong}, []byte("-9223372036854775808"), binary.LittleEndian.AppendUint64(nil, 1<<63), int64(math.MinInt64), int64(math.MinInt64)},
		{mysqlField{fieldType: fieldTypeLongLong, flags: flagUnsigned}, []byte("42"), binary.LittleEndian.AppendUint64(nil, 42), int64(42), int64(42)},
		{mysqlField{fieldType: fieldTypeLongLong, flags: flagUnsigned}, []byte("9223372036854775807"), binary.LittleEndian.AppendUint64(nil, math.MaxInt64), int64(math.MaxInt64), int64(math.MaxInt64)},
		{mysqlField{fieldType: fieldTypeLongLong, flags: flagUnsigned}, []byte("9223372036854775808"), binary.LittleEndian.AppendUint64(nil, uint64(math.MaxInt64)+1), []byte("9223372036854775808"), []byte("9223372036854775808")},
		{mysqlField{fieldType: fieldTypeLongLong, flags: flagUnsigned}, []byte("18446744073709551615"), binary.LittleEndian.AppendUint64(nil, math.MaxUint64), []byte("18446744073709551615"), []byte("18446744073709551615")},
		{mysqlField{fieldType: fieldTypeFloat}, []byte("1.25"), binary.LittleEndian.AppendUint32(nil, math.Float32bits(1.25)), float32(1.25), float32(1.25)},
		{mysqlField{fieldType: fieldTypeDouble}, []byte("-2.5"), binary.LittleEndian.AppendUint64(nil, math.Float64bits(-2.5)), float64(-2.5), float64(-2.5)},
		{mysqlField{fieldType: fieldTypeNewDecimal}, []byte("123.4500"), []byte("123.4500"), []byte("123.4500"), []byte("123.4500")},
		{mysqlField{fieldType: fieldTypeString}, []byte{}, []byte{}, []byte{}, []byte{}},
		{mysqlField{fieldType: fieldTypeBLOB}, []byte{0, 255}, []byte{0, 255}, []byte{0, 255}, []byte{0, 255}},
		{mysqlField{fieldType: fieldTypeBLOB}, bytes.Repeat([]byte{'x'}, 250), bytes.Repeat([]byte{'x'}, 250), bytes.Repeat([]byte{'x'}, 250), bytes.Repeat([]byte{'x'}, 250)},
		{mysqlField{fieldType: fieldTypeBLOB}, bytes.Repeat([]byte{'x'}, 251), bytes.Repeat([]byte{'x'}, 251), bytes.Repeat([]byte{'x'}, 251), bytes.Repeat([]byte{'x'}, 251)},
		{mysqlField{fieldType: fieldTypeBLOB}, bytes.Repeat([]byte{'x'}, 65535), bytes.Repeat([]byte{'x'}, 65535), bytes.Repeat([]byte{'x'}, 65535), bytes.Repeat([]byte{'x'}, 65535)},
		{mysqlField{fieldType: fieldTypeBLOB}, bytes.Repeat([]byte{'x'}, 65536), bytes.Repeat([]byte{'x'}, 65536), bytes.Repeat([]byte{'x'}, 65536), bytes.Repeat([]byte{'x'}, 65536)},
		{mysqlField{fieldType: fieldTypeNULL}, nil, nil, nil, nil},
		{mysqlField{fieldType: fieldTypeDate}, []byte("2026-09-30"), []byte{0xea, 7, 9, 30}, []byte("2026-09-30"), []byte("2026-09-30")},
		{mysqlField{fieldType: fieldTypeNewDate}, []byte("2026-09-30"), []byte{0xea, 7, 9, 30}, []byte("2026-09-30"), []byte("2026-09-30")},
		{mysqlField{fieldType: fieldTypeTime}, []byte("-49:02:03"), []byte{1, 2, 0, 0, 0, 1, 2, 3}, []byte("-49:02:03"), []byte("-49:02:03")},
	}
	for _, bp := range []bool{false, true} {
		for _, parseTime := range []bool{false, true} {
			t.Run(fmt.Sprintf("binary=%v/parseTime=%v", bp, parseTime), func(t *testing.T) {
				fields := make([]mysqlField, len(columns))
				want := make([]driver.Value, len(columns))
				var payload []byte
				if bp {
					payload = make([]byte, 1+(len(columns)+7+2)/8)
				}
				for i, col := range columns {
					fields[i] = col.field
					want[i] = col.textValue
					if bp {
						want[i] = col.binaryValue
						if col.binary == nil {
							payload[1+(i+2)/8] |= 1 << uint((i+2)%8)
							continue
						}
						switch col.field.fieldType {
						case fieldTypeTiny, fieldTypeShort, fieldTypeYear, fieldTypeInt24, fieldTypeLong, fieldTypeLongLong, fieldTypeFloat, fieldTypeDouble:
							payload = append(payload, col.binary...)
						default:
							payload = appendLengthEncodedString(payload, string(col.binary))
						}
					} else if col.text == nil {
						payload = append(payload, 0xfb)
					} else {
						payload = appendLengthEncodedString(payload, string(col.text))
					}
					if parseTime && (col.field.fieldType == fieldTypeDate || col.field.fieldType == fieldTypeNewDate) {
						want[i] = date
					}
				}
				rows, _, mc := rowsTestPacket(bp, fields, payload, parseTime)
				mc.cfg.tinyInt1IsBool = true
				got := make([]driver.Value, len(columns))
				if err := rows.Next(got); err != nil {
					t.Fatal(err)
				}
				for i := range got {
					if !reflect.DeepEqual(got[i], want[i]) {
						t.Errorf("column %d: got %T(%v), want %T(%v)", i, got[i], got[i], want[i], want[i])
					}
				}
			})
		}
	}
}

func TestRowsMalformedPackets(t *testing.T) {
	for _, bp := range []bool{false, true} {
		for _, payload := range [][]byte{{0xfc}, {0xfd, 1}, {5, 'a'}, {1, 'a', 0}, {0xfc, 251, 0, 'a'}, {0xfd, 0, 0, 1, 'a'}} {
			if bp {
				payload = append([]byte{0, 0}, payload...)
			}
			rows, _, _ := rowsTestPacket(bp, []mysqlField{{fieldType: fieldTypeString}}, payload, false)
			if err := rows.Next(make([]driver.Value, 1)); !errors.Is(err, ErrMalformPkt) {
				t.Fatalf("binary=%v packet=%x: %v", bp, payload, err)
			}
		}
	}
	for _, payload := range [][]byte{{0}, {0, 0, 1}} {
		rows, _, _ := rowsTestPacket(true, []mysqlField{{fieldType: fieldTypeLongLong}}, payload, false)
		if err := rows.Next(make([]driver.Value, 1)); !errors.Is(err, ErrMalformPkt) {
			t.Fatalf("truncated binary packet %x: %v", payload, err)
		}
	}
	rows, _, _ := rowsTestPacket(true, []mysqlField{{fieldType: fieldTypeLong}}, []byte{0, 0, 1, 'a'}, false)
	if err := rows.Next(make([]driver.Value, 1)); !errors.Is(err, ErrMalformPkt) {
		t.Fatalf("truncated binary integer: %v", err)
	}
	rows, _, _ = rowsTestPacket(true, []mysqlField{{fieldType: 100}}, []byte{0, 0, 1, 'a'}, false)
	if err := rows.Next(make([]driver.Value, 1)); err == nil || err.Error() != "unknown field type 100" {
		t.Fatalf("unknown binary field type: %v", err)
	}
}

// Each payload holds two string columns. A nil want means ErrMalformPkt.
var rowsLengthPrefixTests = []struct {
	payload  []byte
	want     []driver.Value
	textOnly bool // binary rows send NULL in the bitmap
}{
	{payload: []byte{1, 'a', 0xfd, 1, 0, 0, 'b'}, want: []driver.Value{[]byte("a"), []byte("b")}},
	{payload: []byte{1, 'a', 0xfe, 2, 0, 0, 0, 0, 0, 0, 0, 'b', 'c'}, want: []driver.Value{[]byte("a"), []byte("bc")}},
	{payload: append([]byte{0xfc, 251, 0}, append(bytes.Repeat([]byte{'x'}, 251), 0)...), want: []driver.Value{bytes.Repeat([]byte{'x'}, 251), []byte{}}},
	{payload: append([]byte{0xfb, 250}, bytes.Repeat([]byte{'x'}, 250)...), want: []driver.Value{nil, bytes.Repeat([]byte{'x'}, 250)}, textOnly: true},
	{payload: []byte{1, 'a', 2, 'b'}},
	{payload: []byte{1, 'a', 0xfc, 1}},
	{payload: []byte{1, 'a', 0xfd, 1, 0}},
	{payload: []byte{1, 'a', 0xfe, 2, 0, 0, 0, 0, 0, 0, 0, 'b'}},
	{payload: []byte{1, 'a', 0xfe, 2, 0, 0, 0, 0, 0, 0}},
	{payload: []byte{1, 'a', 0xfe, 0, 0, 0, 0, 1, 0, 0, 0}},
	{payload: []byte{1, 'a', 0xfe, 0, 0, 0, 0, 0, 0, 0, 1}},
}

func TestRowsLengthPrefixes(t *testing.T) {
	fields := []mysqlField{{fieldType: fieldTypeString}, {fieldType: fieldTypeString}}
	for _, bp := range []bool{false, true} {
		for _, tt := range rowsLengthPrefixTests {
			if bp && tt.textOnly {
				continue
			}
			payload := tt.payload
			if bp {
				payload = append([]byte{0, 0}, payload...)
			}
			rows, _, _ := rowsTestPacket(bp, fields, payload, false)
			got := make([]driver.Value, len(fields))
			err := rows.Next(got)
			if tt.want == nil {
				if !errors.Is(err, ErrMalformPkt) {
					t.Fatalf("binary=%v packet=%x: %v", bp, payload, err)
				}
				continue
			}
			if err != nil || !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("binary=%v packet=%x: got %q, %v", bp, payload, got, err)
			}
			for i, v := range got {
				if b, ok := v.([]byte); ok && cap(b) != len(b) {
					t.Fatalf("binary=%v column %d: cap %d, want %d", bp, i, cap(b), len(b))
				}
			}
		}
	}
}

func TestRowsRepeatedEOF(t *testing.T) {
	for _, bp := range []bool{false, true} {
		for _, deprecateEOF := range []bool{false, true} {
			payload := []byte{iEOF, 0, 0, byte(statusMoreResultsExists), 0}
			if deprecateEOF {
				payload = append(payload, 0, 0)
			}
			rows, conn, mc := rowsTestPacket(bp, []mysqlField{{fieldType: fieldTypeString}}, payload, false)
			if deprecateEOF {
				mc.capabilities |= clientDeprecateEOF
			}
			values := make([]driver.Value, 1)
			if err := rows.Next(values); err != io.EOF {
				t.Fatal(err)
			}
			reads := conn.reads
			if err := rows.Next(values); err != io.EOF {
				t.Fatal(err)
			}
			if conn.reads != reads || !rows.(driver.RowsNextResultSet).HasNextResultSet() {
				t.Fatal("read beyond EOF or lost next result set status")
			}
		}
	}
}

func TestRowsNextEmptyColumnsAllocations(t *testing.T) {
	for _, bp := range []bool{false, true} {
		payload := []byte{0, 0, 0}
		if bp {
			payload = append([]byte{0, 0}, payload...)
		}
		fields := []mysqlField{{fieldType: fieldTypeString}, {fieldType: fieldTypeVarString}, {fieldType: fieldTypeBLOB}}
		rows, conn, mc := rowsTestPacket(bp, fields, payload, false)
		packet := bytes.Clone(conn.data)
		values := make([]driver.Value, len(fields))
		allocs := testing.AllocsPerRun(100, func() {
			conn.data = packet
			mc.sequence = 0
			if err := rows.Next(values); err != nil {
				panic(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("binary=%v: Next allocations = %v, want 0", bp, allocs)
		}
		for i, v := range values {
			if b, ok := v.([]byte); !ok || b == nil || len(b) != 0 {
				t.Fatalf("binary=%v column %d: got %T(%v), want empty []byte", bp, i, v, v)
			}
		}
	}
}

func TestParseTextInt(t *testing.T) {
	for _, tc := range []struct {
		s    string
		fast bool // parseTextInt answers; otherwise the caller uses strconv
	}{
		{"0", true}, {"-0", true}, {"42", true}, {"-42", true}, {"000123", true},
		{"9223372036854775807", true}, {"-9223372036854775808", true},
		{"9223372036854775808", false}, {"-9223372036854775809", false}, {"18446744073709551615", false},
		{"", false}, {"-", false}, {"+1", false}, {" 1", false}, {"1_000", false}, {"1.5", false},
	} {
		got, ok := parseTextInt([]byte(tc.s))
		if ok != tc.fast {
			t.Errorf("parseTextInt(%q) ok = %v, want %v", tc.s, ok, tc.fast)
		}
		if want, err := strconv.ParseInt(tc.s, 10, 64); ok && (err != nil || got != want) {
			t.Errorf("parseTextInt(%q) = %d; strconv.ParseInt gives %d, %v", tc.s, got, want, err)
		}
	}
}
