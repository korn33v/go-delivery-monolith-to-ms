package catalogcache

import (
	"context"
	"net"
	"testing"
	"time"
)

// A TCP listener accepts the connection but never answers Redis commands.
func TestRedisTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	r := NewRedis(listener.Addr().String(), 30*time.Millisecond)
	defer r.Close()
	start := time.Now()
	_, found, err := r.Get(context.Background(), "slow")
	if err == nil || found || time.Since(start) > time.Second {
		t.Fatalf("found=%t err=%v duration=%s", found, err, time.Since(start))
	}
}
