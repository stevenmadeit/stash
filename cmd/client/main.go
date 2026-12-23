package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
)

func main() {
	conn, err := net.Dial("tcp", "127.0.0.1:6380")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	input := bufio.NewScanner(os.Stdin)
	input.Buffer(make([]byte, 1024), 1024*1024)
	reader := bufio.NewReader(conn)
	for input.Scan() {
		if _, err := fmt.Fprintln(conn, input.Text()); err != nil {
			log.Fatal(err)
		}
		response, err := reader.ReadString('\n')
		if err != nil {
			log.Fatal(err)
		}
		fmt.Print(response)
	}
	if err := input.Err(); err != nil {
		log.Fatal(err)
	}
}
