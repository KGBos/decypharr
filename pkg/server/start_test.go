package server

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

func TestStartReturnsHTTPBindError(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	config.Reset()
	t.Cleanup(config.Reset)
	config.SetConfigPath(t.TempDir())
	cfg := config.Get()
	cfg.BindAddress = "127.0.0.1"
	cfg.Port = port

	server := newTestServer(t)
	result := make(chan error, 1)
	go func() { result <- server.Start(t.Context()) }()
	select {
	case err := <-result:
		var op *net.OpError
		if !errors.As(err, &op) || op.Op != "listen" {
			t.Fatalf("Start returned %v, want listener error", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start did not return the listener error")
	}
}
