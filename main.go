package main

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)
const timeout=30
const maxLine = 4096 
const maxKeys=1000
var ErrStoreFull = errors.New("store full")
type Store struct {
	mu   sync.RWMutex
	data map[string]string
	file *os.File
}

func (s *Store) set(key, value string) {
	
	s.data[key] = value
}

func (s *Store) get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

func (s *Store) save(parts []string) (error) {

comand:=parts[0]+ " "+parts[1]+" "+parts[2]+"\n"
	s.mu.Lock()
if len(s.data)>=maxKeys{
return ErrStoreFull
}
	defer s.mu.Unlock()
	_,err:=s.file.WriteString(comand)
if err!=nil{
return err
}
s.set(parts[1],parts[2])
	return err
}

func handleConnection(conn net.Conn, store *Store) {
	defer conn.Close()
	
	scanner := bufio.NewScanner(conn)
	writer := bufio.NewWriter(conn)
conn.SetReadDeadline(time.Now().Add(timeout * time.Second))
	scanner.Buffer(make([]byte, 0, 4096), maxLine)
	for scanner.Scan() {
	
err:=conn.SetReadDeadline(time.Now().Add(timeout * time.Second))
if err !=nil{
log.Printf("set deadline: %v", err)
}
		line := strings.TrimSpace(scanner.Text())
		parts := strings.SplitN(line, " ", 3)

		if len(parts) >= 3 && strings.EqualFold(parts[0], "SET") {
		
	
		
			saved:=store.save(parts)
			if saved!=nil{
 				if errors.Is(saved, ErrStoreFull) {
        			fmt.Fprintln(writer, "ERR store full")
				}
			fmt.Fprintln(writer, "something went wrong plaese try again")
			}else{
			fmt.Fprintln(writer, "OK")}
			

		} else if len(parts) == 2 && strings.EqualFold(parts[0], "GET") {
			value, ok := store.get(parts[1])
			if ok {
				fmt.Fprintln(writer, value)
			} else {
				fmt.Fprintln(writer, "(nil)")
			}
		} else {
			fmt.Fprintln(writer, "Use: SET key value or GET key")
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
const maxConns = 3 // small while testing, raise it later

func main() {
	listener, err := net.Listen("tcp", ":6380")
	if err != nil {
		panic(err)
	}
	defer listener.Close()

	store := &Store{data: make(map[string]string)}

	// ---- replay the log ----
	file, err := os.OpenFile("data.log", os.O_CREATE|os.O_RDONLY, 0644)
	if err != nil {
		log.Fatal(err)
	}
	reader := bufio.NewReader(file)
	var length int64 = 0
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			break
		}
		length += int64(len(line))
		line = strings.TrimSpace(line)
		parts := strings.SplitN(line, " ", 3)
		if len(parts) >= 3 && strings.EqualFold(parts[0], "SET") {
			store.set(parts[1], parts[2])
		}
	}
	if err := os.Truncate("data.log", length); err != nil {
		log.Fatal(err)
	}
	file.Close()

	// ---- reopen the log for appending ----
	file, err = os.OpenFile("data.log", os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		log.Fatal(err)
	}
	store.file = file
	defer store.file.Close()

	// ---- the seats ----
	seats := make(chan struct{}, maxConns)

	fmt.Println("KV store listening on :6380")
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("accept error:", err)
			continue
		}

		select {
		case seats <- struct{}{}: // a seat was free, we took it
			go func() {
				defer func() { <-seats }() // when this client ends, free the seat
				handleConnection(conn, store)
			}()
		default: // no free seat
			fmt.Fprintln(conn, "ERR server busy")
			conn.Close()
		}
	}
}