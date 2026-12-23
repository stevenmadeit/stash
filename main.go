package main

import (
	"errors"
	"log"
	"net"

	"stash/server"
	"stash/store"
)

func main() {
	listener, err := net.Listen("tcp", ":6380")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	log.Println("Stash listening on :6380")
	if err := server.Serve(listener, store.New()); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Fatal(err)
	}
}
