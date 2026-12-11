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
func (s *Store) del(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.data[key]; !ok {
		return false, nil // nothing to delete, nothing to log
	}
	if _, err := s.file.WriteString("DEL " + key + "\n"); err != nil {
		return false, err // log failed → leave the map alone
	}
	delete(s.data, key)
	return true, nil
}
type Command struct{
Name string
Key string
Value string
}

func parse(line string) (Command, bool) {
	parts := strings.SplitN(strings.TrimSpace(line), " ", 3)
	name := strings.ToUpper(parts[0])

	switch {
	case name == "SET" && len(parts) == 3:
		return Command{Name: name, Key: parts[1], Value: parts[2]}, true
	case (name == "GET" || name == "DEL") && len(parts) == 2:
		return Command{Name: name, Key: parts[1]}, true
	}
	return Command{}, false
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
    if err := store.save(parts); err != nil {
        if errors.Is(err, ErrStoreFull) {
            fmt.Fprintln(writer, "ERR store full")
        } else {
            log.Printf("save failed: %v", err)
            fmt.Fprintln(writer, "ERR could not save")
        }
    } else {
        fmt.Fprintln(writer, "OK")
    }
} else if len(parts) == 2 && strings.EqualFold(parts[0], "GET") {
    value, ok := store.get(parts[1])
    if ok {
        fmt.Fprintln(writer, value)
    } else {
        fmt.Fprintln(writer, "(nil)")
    }
} else if len(parts) == 2 && strings.EqualFold(parts[0], "DEL") {
    existed, err := store.del(parts[1])
    if err != nil {
        log.Printf("delete failed: %v", err)
        fmt.Fprintln(writer, "ERR could not delete")
    } else if existed {
        fmt.Fprintln(writer, "1")
    } else {
        fmt.Fprintln(writer, "0")
    }
} else {
    fmt.Fprintln(writer, "Use: SET key value, GET key or DEL key")
}

if err := writer.Flush(); err != nil {   // once, outside the chain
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
		}else if len(parts)>=2 && strings.EqualFold(parts[0], "DEL"){
		delete(store.data,parts[1])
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