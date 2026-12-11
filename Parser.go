package main

import "strings"

// parse turns one line into a Command.
// It is the ONLY place that knows the line format, and both the live
// handler and the log replay use it, so they can never drift apart.
// ok is false for unknown commands or the wrong number of arguments.
func parse(line string) (cmd Command, ok bool) {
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