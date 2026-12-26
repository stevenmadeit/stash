package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"time"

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
	compactSize := flag.Int64("compact-size", 10*1024*1024, "automatically compact the WAL at this size in bytes; 0 disables")
	flag.Parse()

	data, err := store.Open(*walPath, *syncWrites)
	if err != nil {
		return err
	}
	defer func() {
		runErr = errors.Join(runErr, data.Close())
	}()
	if err := data.SetCompactionThreshold(*compactSize); err != nil {
		return err
	}
	stopCleaner, err := data.StartExpiryCleaner(time.Second)
	if err != nil {
		return err
	}
	defer stopCleaner()

	listener, err := net.Listen("tcp", ":6380")
	if err != nil {
		return err
	}
	defer listener.Close()

	log.Println("Stash listening on :6380")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := server.ServeContext(ctx, listener, data); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
