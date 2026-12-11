package main

import (
	"fmt"
	"log"
	"net"
)

func main() {
	// Recover state BEFORE accepting anyone.
	store, err := OpenStore(logPath)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	seats := make(chan struct{}, maxConns) // one token per connected client
	log.Printf("KV store listening on %s", listenAddr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("accept error:", err)
			continue
		}

		select {
		case seats <- struct{}{}: // a seat was free, we took it
			go func() {
				defer func() { <-seats }() // give the seat back when this client ends
				handleConnection(conn, store)
			}()
		default: // no free seat
			fmt.Fprintln(conn, "ERR server busy")
			conn.Close()
		}
	}
}