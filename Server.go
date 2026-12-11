package main

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"time"
)

func handleConnection(conn net.Conn, store *Store) {
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, 4096), maxLine)
	writer := bufio.NewWriter(conn)

	extendDeadline := func() {
		if err := conn.SetReadDeadline(time.Now().Add(idleTimeout)); err != nil {
			log.Printf("set deadline: %v", err)
		}
	}
	extendDeadline() // covers the very first wait

	for scanner.Scan() {
		extendDeadline() // client proved it is alive, restart the clock

		cmd, ok := parse(scanner.Text())
		if !ok {
			fmt.Fprintln(writer, "Use: SET key value, GET key or DEL key")
		} else {
			switch cmd.Name {
			case "SET":
				if err := store.save(cmd.Key, cmd.Value); err != nil {
					if errors.Is(err, ErrStoreFull) {
						fmt.Fprintln(writer, "ERR store full")
					} else {
						log.Printf("save failed: %v", err) // details stay on the server
						fmt.Fprintln(writer, "ERR could not save")
					}
				} else {
					fmt.Fprintln(writer, "OK")
				}
			case "GET":
				if value, found := store.get(cmd.Key); found {
					fmt.Fprintln(writer, value)
				} else {
					fmt.Fprintln(writer, "(nil)")
				}
			case "DEL":
				existed, err := store.del(cmd.Key)
				if err != nil {
					log.Printf("delete failed: %v", err)
					fmt.Fprintln(writer, "ERR could not delete")
				} else if existed {
					fmt.Fprintln(writer, "1")
				} else {
					fmt.Fprintln(writer, "0")
				}
			}
		}

		if err := writer.Flush(); err != nil {
			return
		}
	}

	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			fmt.Fprintln(writer, "ERR line too long")
			writer.Flush()
		}
		log.Printf("connection %s closed: %v", conn.RemoteAddr(), err)
	}
}