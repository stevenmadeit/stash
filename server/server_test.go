package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"stash/store"
)

func startTestServer(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	data, err := store.Open(filepath.Join(t.TempDir(), "server.wal"), false)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- Serve(listener, data)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Errorf("Serve() returned %v; want net.ErrClosed", err)
		}
		if err := data.Close(); err != nil {
			t.Errorf("close test store: %v", err)
		}
	})
	return listener.Addr().String()
}

func sendCommand(t *testing.T, reader *bufio.Reader, conn net.Conn, command string) string {
	t.Helper()

	if _, err := fmt.Fprintln(conn, command); err != nil {
		t.Fatal(err)
	}
	response, err := reader.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func TestProtocol(t *testing.T) {
	address := startTestServer(t)
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := bufio.NewReader(conn)

	tests := []struct {
		command string
		want    string
	}{
		{"SET greeting hello from Stash", "OK\n"},
		{"GET greeting", "VALUE hello from Stash\n"},
		{"TTL greeting", "TTL -1\n"},
		{"SETEX temporary 60 hello with spaces", "OK\n"},
		{"EXPIRE temporary 30", "OK\n"},
		{"COMPACT", "OK\n"},
		{"COMPACT extra", "ERR usage: COMPACT\n"},
		{"GET absent", "NOT_FOUND\n"},
		{"TTL absent", "TTL -2\n"},
		{"DEL greeting", "DELETED\n"},
		{"DEL greeting", "NOT_FOUND\n"},
		{"GET", "ERR usage: GET key\n"},
		{"SET only-key", "ERR usage: SET key value\n"},
		{"BOGUS x", "ERR unknown command: BOGUS\n"},
	}

	for _, test := range tests {
		if got := sendCommand(t, reader, conn, test.command); got != test.want {
			t.Errorf("%q response = %q; want %q", test.command, got, test.want)
		}
	}
	for _, command := range []struct {
		line string
		max  int64
	}{
		{"TTL temporary", 30},
	} {
		got := sendCommand(t, reader, conn, command.line)
		seconds, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(got, "TTL ")), 10, 64)
		if err != nil || seconds < 0 || seconds > command.max {
			t.Errorf("%q response = %q; want TTL seconds in [0,%d]", command.line, got, command.max)
		}
	}
}

func TestServeContextClosesClients(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ServeContext(ctx, listener, store.New())
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeContext() = %v; want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeContext() did not stop after cancellation")
	}
}

func TestConcurrentClients(t *testing.T) {
	address := startTestServer(t)
	const clients = 48
	var wg sync.WaitGroup
	errors := make(chan error, clients)

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", address)
			if err != nil {
				errors <- err
				return
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)

			key := fmt.Sprintf("key-%d", i)
			value := fmt.Sprintf("value-%d", i)
			if got := clientCommand(reader, conn, "SET "+key+" "+value); got != "OK\n" {
				errors <- fmt.Errorf("SET response = %q", got)
				return
			}
			if got := clientCommand(reader, conn, "GET "+key); got != "VALUE "+value+"\n" {
				errors <- fmt.Errorf("GET response = %q", got)
			}

			// All clients also contend on one key to exercise concurrent access to the same map entry.
			clientCommand(reader, conn, "SET shared "+value)
			if got := clientCommand(reader, conn, "GET shared"); !strings.HasPrefix(got, "VALUE value-") {
				errors <- fmt.Errorf("shared GET response = %q", got)
			}
		}(i)
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
}

func clientCommand(reader *bufio.Reader, conn net.Conn, command string) string {
	if _, err := fmt.Fprintln(conn, command); err != nil {
		return "write error: " + err.Error()
	}
	response, err := reader.ReadString('\n')
	if err != nil {
		return "read error: " + err.Error()
	}
	return response
}

func TestClientDisconnectDoesNotStopServer(t *testing.T) {
	address := startTestServer(t)
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	conn, err = net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got := sendCommand(t, bufio.NewReader(conn), conn, "GET missing"); got != "NOT_FOUND\n" {
		t.Fatalf("response after disconnect = %q; want NOT_FOUND", got)
	}
}
