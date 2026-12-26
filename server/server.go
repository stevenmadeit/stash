package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"stash/store"
)

func Serve(listener net.Listener, data *store.Store) error {
	return ServeContext(context.Background(), listener, data)
}

func ServeContext(ctx context.Context, listener net.Listener, data *store.Store) error {
	if listener == nil {
		return fmt.Errorf("listener is nil")
	}
	if data == nil {
		return fmt.Errorf("store is nil")
	}

	var clientsMu sync.Mutex
	clients := make(map[net.Conn]struct{})
	var handlers sync.WaitGroup
	serveDone := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
		case <-serveDone:
		}
		if ctx.Err() != nil {
			_ = listener.Close()
			clientsMu.Lock()
			for conn := range clients {
				_ = conn.Close()
			}
			clientsMu.Unlock()
		}
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			close(serveDone)
			<-watcherDone
			handlers.Wait()
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		clientsMu.Lock()
		if ctx.Err() != nil {
			clientsMu.Unlock()
			_ = conn.Close()
			close(serveDone)
			<-watcherDone
			handlers.Wait()
			return nil
		}
		clients[conn] = struct{}{}
		handlers.Add(1)
		clientsMu.Unlock()
		go func(conn net.Conn) {
			defer handlers.Done()
			defer func() {
				clientsMu.Lock()
				delete(clients, conn)
				clientsMu.Unlock()
			}()
			handleConn(conn, data)
		}(conn)
	}
}

func handleConn(conn net.Conn, data *store.Store) {
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 1024), 1024*1024)
	for scanner.Scan() {
		if _, err := io.WriteString(conn, execute(scanner.Text(), data)); err != nil {
			return
		}
	}
}

func execute(line string, data *store.Store) string {
	line = strings.TrimLeftFunc(line, unicode.IsSpace)
	if line == "" {
		return "ERR empty command\n"
	}

	commandEnd := strings.IndexFunc(line, unicode.IsSpace)
	command, rest := line, ""
	if commandEnd >= 0 {
		command = line[:commandEnd]
		rest = strings.TrimLeftFunc(line[commandEnd:], unicode.IsSpace)
	}

	switch strings.ToUpper(command) {
	case "SET":
		key, value, ok := takeToken(rest)
		if !ok || value == "" {
			return "ERR usage: SET key value\n"
		}
		if err := data.Set(key, value); err != nil {
			return fmt.Sprintf("ERR storage: %v\n", err)
		}
		return "OK\n"

	case "SETEX":
		key, rest, ok := takeToken(rest)
		if !ok {
			return "ERR usage: SETEX key seconds value\n"
		}
		seconds, value, ok := takeToken(rest)
		if !ok || value == "" {
			return "ERR usage: SETEX key seconds value\n"
		}
		ttl, ok := parseSeconds(seconds)
		if !ok {
			return "ERR seconds must be a valid duration\n"
		}
		if err := data.SetWithTTL(key, value, ttl); err != nil {
			return fmt.Sprintf("ERR storage: %v\n", err)
		}
		return "OK\n"

	case "EXPIRE":
		args := strings.Fields(rest)
		if len(args) != 2 {
			return "ERR usage: EXPIRE key seconds\n"
		}
		ttl, ok := parseSeconds(args[1])
		if !ok {
			return "ERR seconds must be a valid duration\n"
		}
		expired, err := data.ExpireAfter(args[0], ttl)
		if err != nil {
			return fmt.Sprintf("ERR storage: %v\n", err)
		}
		if expired {
			return "OK\n"
		}
		return "NOT_FOUND\n"

	case "COMPACT":
		if strings.TrimSpace(rest) != "" {
			return "ERR usage: COMPACT\n"
		}
		if _, _, err := data.Compact(); err != nil {
			return fmt.Sprintf("ERR storage: %v\n", err)
		}
		return "OK\n"

	case "GET", "DEL", "TTL":
		args := strings.Fields(rest)
		if len(args) != 1 {
			return "ERR usage: " + strings.ToUpper(command) + " key\n"
		}
		key := args[0]
		switch strings.ToUpper(command) {
		case "GET":
			value, ok := data.Get(key)
			if !ok {
				return "NOT_FOUND\n"
			}
			return "VALUE " + value + "\n"
		case "TTL":
			remaining, exists, hasExpiry := data.TTL(key)
			if !exists {
				return "TTL -2\n"
			}
			if !hasExpiry {
				return "TTL -1\n"
			}
			return fmt.Sprintf("TTL %d\n", int64(remaining/time.Second))
		}
		deleted, err := data.Delete(key)
		if err != nil {
			return fmt.Sprintf("ERR storage: %v\n", err)
		}
		if deleted {
			return "DELETED\n"
		}
		return "NOT_FOUND\n"

	default:
		return "ERR unknown command: " + command + "\n"
	}
}

func takeToken(input string) (string, string, bool) {
	input = strings.TrimLeftFunc(input, unicode.IsSpace)
	if input == "" {
		return "", "", false
	}
	end := strings.IndexFunc(input, unicode.IsSpace)
	if end < 0 {
		return input, "", true
	}
	return input[:end], strings.TrimLeftFunc(input[end:], unicode.IsSpace), true
}

func parseSeconds(input string) (time.Duration, bool) {
	seconds, err := strconv.ParseInt(input, 10, 64)
	if err != nil {
		return 0, false
	}
	maxSeconds := int64(^uint64(0)>>1) / int64(time.Second)
	if seconds > maxSeconds || seconds < -maxSeconds {
		return 0, false
	}
	return time.Duration(seconds) * time.Second, true
}
