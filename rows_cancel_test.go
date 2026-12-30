package mysql

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestRowsCloseCancelDuringDrain(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	mc := &mysqlConn{cfg: NewConfig(), netConn: client, rawConn: client, buf: newBuffer(), closech: make(chan struct{})}
	mc.startWatcher()
	defer mc.cleanup()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := mc.watchCancel(ctx); err != nil {
		t.Fatal(err)
	}
	rows := &mysqlRows{mc: mc, finish: mc.finish}
	done := make(chan error, 1)
	go func() { done <- rows.Close() }()
	// A completed write means Close has begun reading the next row.
	if err := server.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Write([]byte{1, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("Close returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		server.Close()
		t.Fatalf("Close ignored cancellation until the server disconnected: %v", <-done)
	}
}
