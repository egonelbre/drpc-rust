package main

import (
	"bytes"
	"context"
	"drpc-rust-conformance/generated"
	"errors"
	"google.golang.org/protobuf/encoding/protowire"
	"io"
	"storj.io/drpc"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcmux"
	"strconv"
)

type typedEcho struct {
	generated.DRPCEchoUnimplementedServer
}

func (typedEcho) Unary(_ context.Context, in *generated.Payload) (*generated.Payload, error) {
	return in, nil
}
func (typedEcho) ServerStream(in *generated.Payload, stream generated.DRPCEcho_ServerStreamStream) error {
	metadata, _ := drpcmetadata.Get(stream.Context())
	count := 3
	switch metadata["response-count"] {
	case "0":
		count = 0
	case "1":
		count = 1
	case "17":
		count = 17
	}
	for i := 0; i < count; i++ {
		if err := stream.Send(in); err != nil {
			return err
		}
		if i == 0 && metadata["pause-after-first"] == "true" {
			return observeCancel(stream.Context(), "download")
		}
	}
	return nil
}
func (typedEcho) ClientStream(stream generated.DRPCEcho_ClientStreamStream) error {
	var out generated.Payload
	metadata, _ := drpcmetadata.Get(stream.Context())
	for {
		in, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&out)
		}
		if err != nil {
			return err
		}
		// The reply contains one bytes field. Bound its encoded length
		// before extending the aggregate, even across many small messages.
		size := len(out.Body) + len(in.Body)
		if protowire.SizeTag(1)+protowire.SizeBytes(size) > 4<<20 {
			return errors.New("upload too large")
		}
		out.Body = append(out.Body, in.Body...)
		if metadata["return-after-first"] == "true" {
			return stream.SendAndClose(&out)
		}
	}
}
func (typedEcho) Bidi(stream generated.DRPCEcho_BidiStream) error {
	for {
		in, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err = stream.Send(in); err != nil {
			return err
		}
	}
}

type combinedHandler struct{ mux *drpcmux.Mux }

func (h combinedHandler) HandleRPC(stream drpc.Stream, path string) error {
	metadata, _ := drpcmetadata.Get(stream.Context())
	if metadata["wait-after-response"] == "true" {
		// A unary or client-streaming caller must return the first response
		// without waiting for this handler to return and send CloseSend.
		var message []byte
		if err := stream.MsgRecv(&message, rawEncoding{}); err != nil {
			return err
		}
		if err := stream.MsgSend(&message, rawEncoding{}); err != nil {
			return err
		}
		<-stream.Context().Done()
		return nil
	}
	if len(path) >= 8 && path[:8] == "/matrix." {
		return h.mux.HandleRPC(stream, path)
	}
	return echoHandler{}.HandleRPC(stream, path)
}
func typedHandler() drpc.Handler {
	mux := drpcmux.New()
	if err := generated.DRPCRegisterEcho(mux, &typedEcho{}); err != nil {
		panic(err)
	}
	return combinedHandler{mux}
}
func typedClient(ctx context.Context, conn drpc.Conn) {
	client := generated.NewDRPCEchoClient(conn)
	input := &generated.Payload{Body: []byte("typed")}
	out, err := client.Unary(ctx, input)
	if err != nil {
		panic(err)
	}
	if !bytes.Equal(out.Body, input.Body) {
		panic("typed unary mismatch")
	}
	server, err := client.ServerStream(ctx, input)
	if err != nil {
		panic(err)
	}
	count := 0
	for {
		out, err := server.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
		if !bytes.Equal(out.Body, input.Body) {
			panic("server stream mismatch")
		}
		count++
	}
	if count != 3 {
		panic("server stream count")
	}
	_ = server.Close()
	for _, messages := range []int{0, 1, 17} {
		server, err := client.ServerStream(drpcmetadata.Add(ctx, "response-count", strconv.Itoa(messages)), input)
		if err != nil {
			panic(err)
		}
		for i := 0; i < messages; i++ {
			out, err := server.Recv()
			if err != nil {
				panic(err)
			}
			if !bytes.Equal(out.Body, input.Body) {
				panic("server stream mismatch")
			}
		}
		if _, err = server.Recv(); err != io.EOF {
			panic("server stream EOF")
		}
		_ = server.Close()
		upload, err := client.ClientStream(ctx)
		if err != nil {
			panic(err)
		}
		for i := 0; i < messages; i++ {
			if err = upload.Send(input); err != nil {
				panic(err)
			}
		}
		out, err = upload.CloseAndRecv()
		if err != nil {
			panic(err)
		}
		if !bytes.Equal(out.Body, bytes.Repeat(input.Body, messages)) {
			panic("client stream count or content mismatch")
		}
		_ = upload.Close()
		for _, burst := range []bool{false, true} {
			bidi, err := client.Bidi(ctx)
			if err != nil {
				panic(err)
			}
			if burst {
				for i := 0; i < messages; i++ {
					if err = bidi.Send(input); err != nil {
						panic(err)
					}
				}
				if err = bidi.CloseSend(); err != nil {
					panic(err)
				}
			}
			for i := 0; i < messages; i++ {
				if !burst {
					if err = bidi.Send(input); err != nil {
						panic(err)
					}
				}
				out, err = bidi.Recv()
				if err != nil {
					panic(err)
				}
				if !bytes.Equal(out.Body, input.Body) {
					panic("bidi mismatch")
				}
			}
			if !burst {
				if err = bidi.CloseSend(); err != nil {
					panic(err)
				}
			}
			if _, err = bidi.Recv(); err != io.EOF {
				panic("bidi EOF")
			}
			_ = bidi.Close()
		}
	}
	// This handler cannot complete normally after the first reply. Stop the
	// generated receive stream early, then use the same connection again.
	earlyCtx, stopEarly := context.WithCancel(drpcmetadata.Add(ctx, "pause-after-first", "true"))
	early, err := client.ServerStream(earlyCtx, input)
	if err != nil {
		panic(err)
	}
	out, err = early.Recv()
	if err != nil {
		panic(err)
	}
	if !bytes.Equal(out.Body, input.Body) {
		panic("early stream response mismatch")
	}
	stopEarly()
	if _, err = early.Recv(); !errors.Is(err, context.Canceled) {
		panic("early stream was not cancelled")
	}
	_ = early.Close()
	out, err = client.Unary(ctx, input)
	if err != nil {
		panic(err)
	}
	if !bytes.Equal(out.Body, input.Body) {
		panic("early-stop reuse mismatch")
	}

}

// Run as the first RPC so any bytes read from the server must be its response.
func typedEarlyResult(ctx context.Context, conn drpc.Conn, responseStarted <-chan struct{}) {
	client := generated.NewDRPCEchoClient(conn)
	upload, err := client.ClientStream(drpcmetadata.Add(ctx, "return-after-first", "true"))
	if err != nil {
		panic(err)
	}
	input := &generated.Payload{Body: []byte("early result")}
	if err = upload.Send(input); err != nil {
		panic(err)
	}
	// CloseAndRecv would itself half-close. Wait for server response bytes
	// before calling it, so a handler waiting for EOF cannot pass this case.
	select {
	case <-responseStarted:
	case <-ctx.Done():
		panic("server did not respond before client half-close")
	}
	out, err := upload.CloseAndRecv()
	if err != nil {
		panic(err)
	}
	if !bytes.Equal(out.Body, input.Body) {
		panic("early result mismatch")
	}
	_ = upload.Close()
	out, err = client.Unary(ctx, input)
	if err != nil {
		panic(err)
	}
	if !bytes.Equal(out.Body, input.Body) {
		panic("early result reuse mismatch")
	}
}
