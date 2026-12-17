package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcmanager"
	"storj.io/drpc/drpcserver"
	"storj.io/drpc/drpcstream"
)

type rpcBenchmark struct {
	name     string
	size     int
	messages int
	cancel   bool
	pipeline bool
}

func (test rpcBenchmark) run(conn *drpcconn.Conn, input, output *[]byte, verify bool) {
	ctx := context.Background()
	if test.cancel {
		cancelled, cancel := context.WithCancel(ctx)
		stream, err := conn.NewStream(cancelled, "/echo", rawEncoding{})
		if err != nil {
			panic(err)
		}
		if err := stream.(*drpcstream.Stream).RawFlush(); err != nil {
			panic(err)
		}
		cancel()
		<-stream.Context().Done()
		<-conn.Unblocked()
	}
	if test.messages == 0 {
		if err := conn.Invoke(ctx, "/echo", rawEncoding{}, input, output); err != nil {
			panic(err)
		}
		if verify && !bytes.Equal(*input, *output) {
			panic("unary payload mismatch")
		}
		return
	}
	stream, err := conn.NewStream(ctx, "/echo", rawEncoding{})
	if err != nil {
		panic(err)
	}
	var sent chan error
	if test.pipeline {
		sent = make(chan error, 1)
		go func() {
			for i := 0; i < test.messages; i++ {
				if err := stream.MsgSend(input, rawEncoding{}); err != nil {
					_ = conn.Close()
					sent <- err
					return
				}
			}
			sent <- stream.CloseSend()
		}()
	}
	for i := 0; i < test.messages; i++ {
		if !test.pipeline {
			if err := stream.MsgSend(input, rawEncoding{}); err != nil {
				panic(err)
			}
		}
		if err := stream.MsgRecv(output, rawEncoding{}); err != nil {
			panic(err)
		}
		if verify && !bytes.Equal(*input, *output) {
			panic("stream payload mismatch")
		}
	}
	if test.pipeline {
		if err := <-sent; err != nil {
			panic(err)
		}
	} else if err := stream.CloseSend(); err != nil {
		panic(err)
	}
	if err := stream.MsgRecv(output, rawEncoding{}); err != io.EOF {
		panic("expected stream EOF")
	}
	if err := stream.Close(); err != nil {
		panic(err)
	}
}

func benchRPC() {
	cases := []rpcBenchmark{{name: "unary_1k", size: 1024}, {name: "cancel_then_unary_1k", size: 1024, cancel: true}}
	for _, size := range []int{64, 4096, 65536, 1048576} {
		cases = append(cases,
			rpcBenchmark{name: fmt.Sprintf("stream_16_messages_%d", size), size: size, messages: 16},
			rpcBenchmark{name: fmt.Sprintf("pipeline_16_messages_%d", size), size: size, messages: 16, pipeline: true},
		)
	}
	for _, tcp := range []bool{false, true} {
		for _, test := range cases {
			if len(os.Args) > 2 && !strings.Contains(test.name, os.Args[2]) {
				continue
			}
			transport := "net_pipe"
			if tcp {
				transport = "tcp"
			}
			// A stuck manager can block even Close. Bound the entire
			// standalone benchmark case, including calibration and teardown.
			watchdog := time.AfterFunc(2*time.Minute, func() {
				panic(fmt.Sprintf("benchmark timed out: %s over %s", test.name, transport))
			})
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
				conn := drpcconn.NewWithOptions(client, drpcconn.Options{Manager: drpcmanager.Options{SoftCancel: true}})
				input := bytes.Repeat([]byte{42}, test.size)
				var output []byte
				test.run(conn, &input, &output, true)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					test.run(conn, &input, &output, false)
				}
				b.StopTimer()
				_ = conn.Close()
				<-done
			})
			watchdog.Stop()
			if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
				"name": test.name, "transport": transport, "iterations": result.N,
				"ns_per_op": result.NsPerOp(), "allocations_per_op": result.AllocsPerOp(), "bytes_per_op": result.AllocedBytesPerOp(),
			}); err != nil {
				panic(err)
			}
		}
	}
}
