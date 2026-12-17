package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"storj.io/drpc"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmanager"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcserver"
	"strconv"
	"strings"
	"sync"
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
	if strings.HasPrefix(path, "/status/") {
		code, err := strconv.ParseUint(strings.TrimPrefix(path, "/status/"), 10, 64)
		if err != nil {
			return err
		}
		return drpcerr.WithCode(errors.New("remote π — 你好 🌍"), code)
	}
	switch path {
	case "/metadata":
		var request []byte
		if err := stream.MsgRecv(&request, rawEncoding{}); err != nil {
			return err
		}
		metadata, _ := drpcmetadata.Get(stream.Context())
		data, err := drpcmetadata.Encode(nil, metadata)
		if err != nil {
			return err
		}
		return stream.MsgSend(&data, rawEncoding{})
	case "/wait":
		if _, err := fmt.Fprintln(os.Stdout, "wait ready"); err != nil {
			return err
		}
		return observeCancel(stream.Context(), "wait")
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
		return drpc.ProtocolError.New("unknown rpc: %q", path)
	}
}

// The next Invoke also cancels a previous call. Let the Rust client wait
// for this signal before sending any further packets.
func observeCancel(ctx context.Context, call string) error {
	<-ctx.Done()
	if _, err := fmt.Fprintln(os.Stdout, call, "cancelled"); err != nil {
		return err
	}
	return ctx.Err()
}

func serveRPC() {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		panic(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	if err := listener.SetDeadline(deadline); err != nil {
		panic(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"address": listener.Addr().String()}); err != nil {
		panic(err)
	}
	// A single client runs all scenarios over the same connection.
	conn, err := listener.Accept()
	listener.Close()
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(deadline); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	// The Rust client ends the test by closing the transport. ServeOne
	// returns the underlying read error on disconnect.
	if err := drpcserver.New(typedHandler()).ServeOne(ctx, conn); err != nil && !errors.Is(err, io.EOF) {
		panic(err)
	}
}

type firstReadConn struct {
	net.Conn
	ready chan struct{}
	once  sync.Once
}

func (conn *firstReadConn) Read(buffer []byte) (int, error) {
	n, err := conn.Conn.Read(buffer)
	if n > 0 {
		conn.once.Do(func() { close(conn.ready) })
	}
	return n, err
}
func clientRPC(address string) {
	transport, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		panic(err)
	}
	observed := &firstReadConn{Conn: transport, ready: make(chan struct{})}
	conn := drpcconn.NewWithOptions(observed, drpcconn.Options{Manager: drpcmanager.Options{SoftCancel: true, SoftCancelGrace: time.Second}})
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	typedEarlyResult(ctx, conn, observed.ready)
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
	// A server reply proves the handler is active before local cancellation.
	callCtx, stopCall := context.WithCancel(ctx)
	waiting, err := conn.NewStream(callCtx, "/cancel-ready", rawEncoding{})
	if err != nil {
		panic(err)
	}
	if err = waiting.MsgRecv(&out, rawEncoding{}); err != nil {
		panic(err)
	}
	if string(out) != "ready" {
		panic("missing cancellation readiness reply")
	}
	stopCall()
	if err = waiting.MsgRecv(&out, rawEncoding{}); !errors.Is(err, context.Canceled) {
		panic("cancelled receive did not report context cancellation")
	}
	// Do not let a newer Invoke mask a missed Cancel on the server. The Rust
	// harness acknowledges this event only after cancellation and handler drop.
	if err = json.NewEncoder(os.Stdout).Encode(map[string]bool{"cancelled": true}); err != nil {
		panic(err)
	}
	var proceed struct {
		Proceed bool `json:"proceed"`
	}
	if err = json.NewDecoder(os.Stdin).Decode(&proceed); err != nil {
		panic(err)
	}
	if !proceed.Proceed {
		panic("missing server cancellation acknowledgement")
	}
	_ = waiting.Close()
	in := []byte("reused after Go cancellation")
	if err = conn.Invoke(ctx, "/echo", rawEncoding{}, &in, &out); err != nil {
		panic(err)
	}
	if !bytes.Equal(out, in) {
		panic("post-cancellation echo mismatch")
	}
	for _, code := range []uint64{0, 1, 12, 77, 1 << 63, ^uint64(0)} {
		err := conn.Invoke(ctx, "/status/"+strconv.FormatUint(code, 10), rawEncoding{}, &in, &out)
		if err == nil || drpcerr.Code(err) != code || err.Error() != "remote π — 你好 🌍" {
			panic("status code or Unicode message mismatch")
		}
		if err = conn.Invoke(ctx, "/echo", rawEncoding{}, &in, &out); err != nil || !bytes.Equal(out, in) {
			panic("reuse after status failed")
		}
	}
	err = conn.Invoke(ctx, "/missing-method", rawEncoding{}, &in, &out)
	if err == nil || drpcerr.Code(err) != 0 || err.Error() != `protocol error: unknown rpc: "/missing-method"` {
		panic("unknown method did not match drpcmux")
	}
	if err = conn.Invoke(ctx, "/echo", rawEncoding{}, &in, &out); err != nil || !bytes.Equal(out, in) {
		panic("reuse after unknown method failed")
	}
	for _, metadata := range []map[string]string{
		{},
		{"": "", "alpha": "π你好", "binary\xff": "\x00\xff\x80", "empty": ""},
		{},
		{"alpha": "replacement"},
		{},
	} {
		if err := conn.Invoke(drpcmetadata.AddPairs(ctx, metadata), "/metadata", rawEncoding{}, &in, &out); err != nil {
			panic(err)
		}
		received, err := drpcmetadata.Decode(out)
		if err != nil {
			panic(err)
		}
		if !maps.Equal(received, metadata) {
			panic("metadata propagation or call isolation mismatch")
		}
	}
	typedClient(ctx, conn)
	// Invoke returns after one response and may leave the server's CloseSend
	// unread. Drain a final stream before closing TCP, otherwise closing with
	// unread bytes can reset the server's socket on Windows and macOS.
	finish, err := conn.NewStream(ctx, "/echo", rawEncoding{})
	if err != nil {
		panic(err)
	}
	in = []byte("finished")
	if err = finish.MsgSend(&in, rawEncoding{}); err != nil {
		panic(err)
	}
	if err = finish.CloseSend(); err != nil {
		panic(err)
	}
	if err = finish.MsgRecv(&out, rawEncoding{}); err != nil || !bytes.Equal(out, in) {
		panic("final echo failed")
	}
	if err = finish.MsgRecv(&out, rawEncoding{}); err != io.EOF {
		panic("final stream did not reach EOF")
	}
	if err = finish.Close(); err != nil {
		panic(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]bool{"ok": true}); err != nil {
		panic(err)
	}
}
