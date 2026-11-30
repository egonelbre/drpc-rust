package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"

	"storj.io/drpc"
	"storj.io/drpc/drpchttp"
)

type httpRequestHandler struct {
	data []byte
	err  error
}

func (h *httpRequestHandler) HandleRPC(stream drpc.Stream, _ string) error {
	h.err = stream.MsgRecv(&h.data, httpFrameEncoding{})
	return nil
}
func httpRequestVectors() {
	type input struct {
		ct   string
		body []byte
	}
	cases := []input{}
	for _, body := range [][]byte{nil, []byte("body"), {0, 255}, []byte(`{"json":true}`)} {
		for _, ct := range []string{"application/proto", "application/json", "application/json; charset=utf-8"} {
			cases = append(cases, input{ct, body})
		}
	}
	frames := [][]byte{nil, {0}, {0, 0, 0, 0}, {0, 0, 0, 0, 0}, {0, 0, 0, 0, 1}, {0, 0, 0, 0, 2, 1}, {0, 0, 0, 0, 3, 'a', 'b', 'c'}, {0, 0, 0, 0, 1, 'x', 255}, {0, 0, 64, 0, 1}, {0, 255, 255, 255, 255}}
	for _, flags := range []byte{1, 127, 128, 255} {
		frames = append(frames, []byte{flags, 0, 0, 0, 0})
	}
	for _, body := range frames {
		cases = append(cases, input{"application/grpc-web+proto", body})
		cases = append(cases, input{"application/grpc-web-text+proto", []byte(base64.StdEncoding.EncodeToString(body))})
	}
	for _, text := range []string{"AAAAAAc=cGF5bG9hZA==", "AAAAAA", "AAAAAA=", "AAAA A==", "\tAAAAAA=", "!!!!AAAA", "AA==", "\r\nAAAA\nAAA=\r\n", "AAAAAAB=", "AAAAAAA=tail", "AAAAAAA=!", "AAAAAAA=AAAA", "AAAAAAA=\r\n"} {
		cases = append(cases, input{"application/grpc-web-text+proto", []byte(text)})
	}
	for _, c := range cases {
		for _, chunk := range []int{1, 2, 3, 5, 1024} {
			request := httptest.NewRequest("POST", "/request", nil)
			request.Header.Set("Content-Type", c.ct)
			request.Body = io.NopCloser(chunkReader{bytes.NewReader(c.body), chunk})
			handler := &httpRequestHandler{}
			drpchttp.New(handler).ServeHTTP(httptest.NewRecorder(), request)
			result := struct {
				ContentType string `json:"content_type"`
				Input       string `json:"input"`
				Chunk       int    `json:"chunk"`
				Error       bool   `json:"error"`
				Message     string `json:"message"`
			}{c.ct, hex.EncodeToString(c.body), chunk, handler.err != nil, hex.EncodeToString(handler.data)}
			if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
				panic(err)
			}
		}
	}
}
