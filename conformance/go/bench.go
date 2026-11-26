package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcserver"
	"testing"
)

func benchRPC() {
	for _, tcp := range []bool{false, true} {
		result := testing.Benchmark(func(b *testing.B) {
			var client, server net.Conn
			if tcp {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					panic(err)
				}
				defer listener.Close()
				accepted := make(chan net.Conn, 1)
				go func() {
					conn, err := listener.Accept()
					if err != nil {
						panic(err)
					}
					accepted <- conn
				}()
				client, err = net.Dial("tcp", listener.Addr().String())
				if err != nil {
					panic(err)
				}
				server = <-accepted
			} else {
				client, server = net.Pipe()
			}
			done := make(chan struct{})
			go func() { defer close(done); _ = drpcserver.New(echoHandler{}).ServeOne(context.Background(), server) }()
			conn := drpcconn.New(client)
			input := make([]byte, 1024)
			var output []byte
			if err := conn.Invoke(context.Background(), "/echo", rawEncoding{}, &input, &output); err != nil || !bytes.Equal(input, output) {
				panic("echo benchmark warmup failed")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := conn.Invoke(context.Background(), "/echo", rawEncoding{}, &input, &output); err != nil {
					panic(err)
				}
			}
			b.StopTimer()
			_ = conn.Close()
			<-done
		})
		mode := "unary_net_pipe_1k"
		if tcp {
			mode = "unary_tcp_1k"
		}
		_ = json.NewEncoder(os.Stdout).Encode(map[string]interface{}{"name": mode, "iterations": result.N, "ns_per_op": result.NsPerOp(), "allocations_per_op": result.AllocsPerOp(), "bytes_per_op": result.AllocedBytesPerOp()})
	}
}
