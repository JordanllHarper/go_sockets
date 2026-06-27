package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	m := map[string]string{}
	connections := map[string]struct{}{}
	shouldConnect := flag.Bool("connect", false, "")
	flag.Parse()
	args := flag.Args()
	hostName := args[0]
	addr := fmt.Sprintf("/tmp/%s.sock", hostName)
	socket, err := net.Listen("unix", addr)
	if err != nil {
		log.Fatalln("Error listening on socket:", err)
	}

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		os.Remove(addr)
		os.Exit(1)
	}()

	if *shouldConnect {
		go func() {
			for {
				dirs, err := scan(hostName)
				if err != nil {
					log.Println("Error scanning:", err)
					return
				}
				if len(dirs) == 0 {
					log.Println("Found no other clients")
					time.Sleep(1 * time.Second)
					continue
				}
				log.Println("Found other clients:", dirs)
				first := dirs[0]
				dialer := net.Dialer{
					LocalAddr: &net.UnixAddr{Name: addr, Net: "unix"},
				}
				if err := os.RemoveAll(addr); err != nil {
					log.Fatalf("Failed to clear old local socket file: %v", err)
				}
				remote := fmt.Sprintf("/tmp/%s", first.Name())
				if _, exists := connections[first.Name()]; exists {
					// already connected
					time.Sleep(1 * time.Second)
					return
				}
				log.Println("Dialing into", remote)
				conn, err := dialer.Dial("unix", remote)
				time.Sleep(1 * time.Second)
				if err != nil {
					log.Println("Error connecting:", err)
					return
				}
				connections[first.Name()] = struct{}{}
				n, err := conn.Write([]byte("PUT val 5"))
				if n == 0 {
					log.Println("No bytes written")
				}
				if err != nil {
					log.Fatalln("Error writing:", err)
				}

				log.Println("Wrote message")

				b := make([]byte, 8)
				n, err = conn.Read(b)
				if err != nil {
					log.Fatalln("Error reading:", err)
				}
				fmt.Println("Read:", string(b[:n]))
			}
		}()
	}

	for {
		conn, err := socket.Accept()
		if err != nil {
			log.Println("Failed to accept conn:", err)
			continue
		}
		remoteAddr := conn.RemoteAddr()
		if remoteAddr.String() == "" {
			log.Println("Closing connection, anonymous user")
			conn.Write([]byte("specify remote address for usage\n"))
			conn.Close()
			continue
		}
		if _, exists := connections[remoteAddr.String()]; exists {
			conn.Close()
			continue
		}
		log.Println("Received connection:", remoteAddr)
		connections[remoteAddr.String()] = struct{}{}
		go handleConnection(m, conn)
	}
}

func handleConnection(values map[string]string, conn net.Conn) {
	defer conn.Close()
	for {
		b := connRead(conn)
		rawReq := string(b)
		log.Println("Received raw req:", rawReq)
		if rawReq == "" {
			break
		}
		req, err := parseRequest(rawReq)
		if err != nil {
			fmt.Println("printing error")
			fmt.Fprintln(conn, err.Error())
			continue
		}
		response, err := performReq(values, req)
		if err != nil {
			fmt.Fprintln(conn, err.Error())
			continue
		}
		fmt.Fprintln(conn, response)
	}
	log.Println("Disconnecting...")
}

type verb string

const (
	verbGet    verb = "GET"
	verbPut    verb = "PUT"
	verbDelete verb = "DELETE"
)

type request struct {
	verb
	key   string
	value string
}

func parseRequest(req string) (request, error) {
	parts := strings.Split(req, " ")
	if len(parts) < 2 {
		fmt.Println("Num parts too small")
		return request{}, fmt.Errorf("invalid number of minimum parts")
	}
	verbPart := strings.TrimSpace(parts[0])
	keyPart := strings.TrimSpace(parts[1])
	switch verbPart {
	case string(verbGet):
		return request{
			verb: verb(verbPart),
			key:  strings.TrimSpace(keyPart),
		}, nil
	case string(verbPut), string(verbDelete):
		if len(parts) < 3 {
			return request{}, fmt.Errorf("invalid number of maximum parts for verb")
		}
		valuePart := strings.TrimSpace(parts[2])
		return request{
			verb:  verb(verbPart),
			key:   keyPart,
			value: valuePart,
		}, nil
	default:
		return request{}, fmt.Errorf("invalid verb")
	}
}

type response = string

func performReq(m map[string]string, req request) (response, error) {
	switch req.verb {
	case verbGet:
		val, ok := m[req.key]
		if !ok {
			return "", fmt.Errorf("not found")
		}
		return val, nil
	case verbPut:
		m[req.key] = req.value
		return "done", nil
	case verbDelete:
		delete(m, req.key)
		return "done", nil
	default:
		panic(fmt.Sprintf("Unhandled verb:%v", req.verb))
	}
}

func connRead(conn net.Conn) []byte {
	total := []byte{}

outer:
	for {
		chunk := make([]byte, 8)
		n, err := conn.Read(chunk)
		log.Printf("Read %v bytes", n)
		switch {
		case n < 8, errors.Is(err, io.EOF):
			break outer
		case err != nil:
			log.Println("Failed reading bytes from connection:", err)
			return nil
		}
		total = append(total, chunk...)
		if chunk[n-1] == '\n' {
			break outer
		}
	}
	return total
}

func scan(host string) ([]os.DirEntry, error) {
	all, err := os.ReadDir("/tmp")
	if err != nil {
		return nil, fmt.Errorf("error scanning:%w", err)
	}

	others := []os.DirEntry{}
	for _, v := range all {
		if fmt.Sprintf("%s.sock", host) == v.Name() ||
			v.IsDir() ||
			!strings.Contains(v.Name(), ".sock") {
			continue
		}
		others = append(others, v)
	}
	return others, nil
}
