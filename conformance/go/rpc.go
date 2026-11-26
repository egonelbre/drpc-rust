package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"storj.io/drpc"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmanager"
	"storj.io/drpc/drpcserver"
	"time"
)

type rawEncoding struct{}

func (rawEncoding) Marshal(m drpc.Message) ([]byte, error) { return *m.(*[]byte), nil }
func (rawEncoding) Unmarshal(data []byte, m drpc.Message) error {
	*m.(*[]byte) = append((*m.(*[]byte))[:0], data...)
	return nil
}

type echoHandler struct{}

func (echoHandler) HandleRPC(stream drpc.Stream, path string) error {
	switch path {
	case "/wait":
		<-stream.Context().Done()
		return stream.Context().Err()
	case "/error":
		return drpcerr.WithCode(errors.New("remote error"), 12)
	case "/echo":
		for {
			var data []byte
			err := stream.MsgRecv(&data, rawEncoding{})
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if err = stream.MsgSend(&data, rawEncoding{}); err != nil {
				return err
			}
		}
	default:
		return drpcerr.WithCode(errors.New("unknown RPC"), 12)
	}
}
func serveRPC() {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer listener.Close()
	_ = json.NewEncoder(os.Stdout).Encode(map[string]string{"address": listener.Addr().String()})
	server := drpcserver.New(typedHandler())
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go func() { _ = server.ServeOne(context.Background(), conn) }()
	}
}
func clientRPC(address string) {
	transport, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		panic(err)
	}
	conn := drpcconn.NewWithOptions(transport, drpcconn.Options{Manager: drpcmanager.Options{SoftCancel: true, SoftCancelGrace: time.Second}})
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, size := range []int{0, 5, 128 * 1024, 4 * 1024 * 1024} {
		in := bytes.Repeat([]byte{42}, size)
		var out []byte
		if err := conn.Invoke(ctx, "/echo", rawEncoding{}, &in, &out); err != nil {
			panic(err)
		}
		if !bytes.Equal(out, in) {
			panic("echo mismatch")
		}
	}
	// Exercise streaming and connection reuse using the real manager/stream stack.
	stream, err := conn.NewStream(ctx, "/echo", rawEncoding{})
	if err != nil {
		panic(err)
	}
	for i := 0; i < 5; i++ {
		in := []byte{byte(i)}
		var out []byte
		if err = stream.MsgSend(&in, rawEncoding{}); err != nil {
			panic(err)
		}
		if err = stream.MsgRecv(&out, rawEncoding{}); err != nil {
			panic(err)
		}
		if len(out) != 1 || out[0] != byte(i) {
			panic("stream mismatch")
		}
	}
	if err = stream.CloseSend(); err != nil {
		panic(err)
	}
	var out []byte
	if err = stream.MsgRecv(&out, rawEncoding{}); err != io.EOF {
		panic("expected EOF")
	}
	_ = stream.Close()
	typedClient(ctx, conn)
	_ = json.NewEncoder(os.Stdout).Encode(map[string]bool{"ok": true})
}
