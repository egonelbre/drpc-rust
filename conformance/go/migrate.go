package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"storj.io/drpc/drpcmigrate"
)

type migrationWriter struct {
	net.Conn
	output bytes.Buffer
}

func (c *migrationWriter) Write(p []byte) (int, error) { return c.output.Write(p) }

type migrationConn struct {
	net.Conn
	input *bytes.Reader
	chunk int
	done  chan struct{}
	once  sync.Once
}

func (c *migrationConn) Read(p []byte) (int, error) {
	if len(p) > c.chunk {
		p = p[:c.chunk]
	}
	return c.input.Read(p)
}
func (c *migrationConn) Close() error { c.once.Do(func() { close(c.done) }); return nil }

type migrationListener struct {
	net.Listener
	conn net.Conn
	done chan struct{}
	once sync.Once
}

func (l *migrationListener) Accept() (net.Conn, error) {
	if l.conn != nil {
		c := l.conn
		l.conn = nil
		return c, nil
	}
	<-l.done
	return nil, net.ErrClosed
}
func (l *migrationListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *migrationListener) Addr() net.Addr { return &net.TCPAddr{} }

type migrationHeaderVector struct {
	Kind   string   `json:"kind"`
	Header string   `json:"header"`
	Writes []string `json:"writes"`
	Counts []int    `json:"counts"`
	Wire   string   `json:"wire"`
}
type migrationRouteVector struct {
	Kind      string `json:"kind"`
	Input     string `json:"input"`
	Chunk     int    `json:"chunk"`
	Route     string `json:"route"`
	Remaining string `json:"remaining"`
}

func migrationVectors() {
	enc := json.NewEncoder(os.Stdout)
	for _, header := range []string{drpcmigrate.DRPCHeader, "", "custom", string([]byte{0, 255, 1})} {
		for _, writes := range [][]string{nil, {""}, {"one", "two"}, {"", "payload"}} {
			base := new(migrationWriter)
			conn := drpcmigrate.NewHeaderConn(base, header)
			v := migrationHeaderVector{Kind: "header", Header: hex.EncodeToString([]byte(header)), Writes: []string{}, Counts: []int{}}
			for _, write := range writes {
				n, err := conn.Write([]byte(write))
				if err != nil {
					panic(err)
				}
				v.Writes = append(v.Writes, hex.EncodeToString([]byte(write)))
				v.Counts = append(v.Counts, n)
			}
			v.Wire = hex.EncodeToString(base.output.Bytes())
			if err := enc.Encode(v); err != nil {
				panic(err)
			}
		}
	}
	inputs := [][]byte{nil, []byte("D"), []byte("DRPC!!!"), []byte("DRPC!!!1"), []byte("DRPC!!!1payload"), []byte("GET / HTTP/1.1"), []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"), {22, 3, 1, 0, 8, 1, 0, 0, 4}, {0, 1, 2, 3, 4, 5, 6, 7, 255, 0}}
	for _, input := range inputs {
		for _, chunk := range []int{1, 2, 8, 32} {
			v := migrationRoute(input, chunk)
			if err := enc.Encode(v); err != nil {
				panic(err)
			}
		}
	}
}
func migrationRoute(input []byte, chunk int) migrationRouteVector {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn := &migrationConn{input: bytes.NewReader(input), chunk: chunk, done: make(chan struct{})}
	base := &migrationListener{conn: conn, done: make(chan struct{})}
	mux := drpcmigrate.NewListenMux(base, 8)
	routes := []net.Listener{mux.Route(drpcmigrate.DRPCHeader), mux.Route(string([]byte{0, 1, 2, 3, 4, 5, 6, 7})), mux.Default()}
	names := []string{"drpc", "binary", "default"}
	type result struct {
		route string
		data  []byte
	}
	results := make(chan result, 3)
	var wait sync.WaitGroup
	for i, route := range routes {
		wait.Add(1)
		go func(name string, route net.Listener) {
			defer wait.Done()
			c, err := route.Accept()
			if err != nil {
				return
			}
			data, err := io.ReadAll(c)
			if err != nil {
				panic(err)
			}
			results <- result{name, data}
		}(names[i], route)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = mux.Run(ctx) }()
	v := migrationRouteVector{Kind: "route", Input: hex.EncodeToString(input), Chunk: chunk, Route: "rejected"}
	select {
	case r := <-results:
		v.Route = r.route
		v.Remaining = hex.EncodeToString(r.data)
	case <-conn.done:
	case <-ctx.Done():
		panic("migration oracle timed out")
	}
	cancel()
	<-done
	wait.Wait()
	_ = conn.Close()
	return v
}
