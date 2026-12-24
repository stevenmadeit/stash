package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"unicode"

	"stash/store"
)

func Serve(listener net.Listener, data *store.Store) error {
	if listener == nil {
		return fmt.Errorf("listener is nil")
	}
	if data == nil {
		return fmt.Errorf("store is nil")
	}

	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go handleConn(conn, data)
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
		keyEnd := strings.IndexFunc(rest, unicode.IsSpace)
		if keyEnd <= 0 {
			return "ERR usage: SET key value\n"
		}
		key := rest[:keyEnd]
		value := strings.TrimLeftFunc(rest[keyEnd:], unicode.IsSpace)
		if value == "" {
			return "ERR usage: SET key value\n"
		}
		if err := data.Set(key, value); err != nil {
			return fmt.Sprintf("ERR storage: %v\n", err)
		}
		return "OK\n"

	case "GET", "DEL":
		args := strings.Fields(rest)
		if len(args) != 1 {
			return "ERR usage: " + strings.ToUpper(command) + " key\n"
		}
		key := args[0]
		if strings.EqualFold(command, "GET") {
			value, ok := data.Get(key)
			if !ok {
				return "NOT_FOUND\n"
			}
			return "VALUE " + value + "\n"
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
