package main

import (
	"errors"
	"flag"
	"log"
	"net"

	"stash/server"
	"stash/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (runErr error) {
	walPath := flag.String("wal", "stash.wal", "path to the write-ahead log")
	syncWrites := flag.Bool("fsync", false, "sync each WAL write to stable storage")
	flag.Parse()

	data, err := store.Open(*walPath, *syncWrites)
	if err != nil {
		return err
	}
	defer func() {
		runErr = errors.Join(runErr, data.Close())
	}()

	listener, err := net.Listen("tcp", ":6380")
	if err != nil {
		return err
	}
	defer listener.Close()

	log.Println("Stash listening on :6380")
	if err := server.Serve(listener, data); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
