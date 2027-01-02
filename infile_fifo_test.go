// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package mysql

import (
	"bytes"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// A named pipe reports a size of 0, but it still has data to read.
func TestInfileNamedPipe(t *testing.T) {
	tests := []struct {
		name         string
		content      string
		maxWriteSize int
		wantPackets  [][]byte
	}{
		{
			name:         "single packet",
			content:      "1,x\n",
			maxWriteSize: defaultPacketSize,
			wantPackets: [][]byte{
				makePacket(2, []byte("1,x\n")),
				makePacket(3, nil),
			},
		},
		{
			name:         "multi packet",
			content:      "1,a\n2,b\n",
			maxWriteSize: 4,
			wantPackets: [][]byte{
				makePacket(2, []byte("1,a\n")),
				makePacket(3, []byte("2,b\n")),
				makePacket(4, nil),
			},
		},
		{
			name:         "empty",
			content:      "",
			maxWriteSize: defaultPacketSize,
			wantPackets: [][]byte{
				makePacket(2, nil),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "infile.fifo")
			if err := syscall.Mkfifo(name, 0o600); err != nil {
				t.Skipf("mkfifo: %v", err)
			}
			RegisterLocalFile(name)
			t.Cleanup(func() { DeregisterLocalFile(name) })

			writerDone := make(chan error, 1)
			go func() {
				// Opening the write end blocks until the driver opens the read end.
				w, err := os.OpenFile(name, os.O_WRONLY, 0)
				if err != nil {
					writerDone <- err
					return
				}
				if tc.content != "" {
					_, err = w.Write([]byte(tc.content))
				}
				if cerr := w.Close(); err == nil {
					err = cerr
				}
				writerDone <- err
			}()

			conn, mc := newRWMockConn(2) // The LOCAL INFILE request was sequence 1.
			mc.rawConn = conn
			mc.maxWriteSize = tc.maxWriteSize
			okSeq := byte(2 + len(tc.wantPackets))
			conn.data = makePacket(okSeq, []byte{iOK, 0, 0, byte(statusInAutocommit), 0, 0, 0})

			err := mc.clearResult().handleInFileRequest(name)
			writerErr := <-writerDone

			var want []byte
			for _, pkt := range tc.wantPackets {
				want = append(want, pkt...)
			}
			if !bytes.Equal(conn.written, want) {
				t.Fatalf("written = %q, want %q", conn.written, want)
			}
			if err != nil {
				t.Fatal(err)
			}
			if writerErr != nil {
				t.Fatal(writerErr)
			}
		})
	}
}
