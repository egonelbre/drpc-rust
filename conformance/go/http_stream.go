package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"strings"

	"storj.io/drpc"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpchttp"
)

type httpStreamHandler struct {
	count int
	fail  bool
}

func (h httpStreamHandler) HandleRPC(stream drpc.Stream, _ string) error {
	var input []byte
	if err := stream.MsgRecv(&input, httpFrameEncoding{}); err != nil {
		return err
	}
	for i := 0; i < h.count; i++ {
		if err := stream.MsgSend(&input, httpFrameEncoding{}); err != nil {
			return err
		}
	}
	if h.fail {
		return drpcerr.WithCode(errors.New("failure"), 7)
	}
	return nil
}
func httpStreamVectors() {
	for _, ct := range []string{"application/proto", "application/json", "application/grpc-web+proto", "application/grpc-web+json", "application/grpc-web-text+proto", "application/grpc-web-text+json"} {
		for _, count := range []int{0, 1, 3} {
			for _, fail := range []bool{false, true} {
				input := []byte("payload")
				if strings.Contains(ct, "grpc-web") {
					input = append([]byte{0, 0, 0, 0, 7}, input...)
				}
				if strings.Contains(ct, "-text") {
					input = []byte(base64.StdEncoding.EncodeToString(input))
				}
				request := httptest.NewRequest("POST", "/stream", bytes.NewReader(input))
				request.Header.Set("Content-Type", ct)
				response := httptest.NewRecorder()
				drpchttp.New(httpStreamHandler{count, fail}).ServeHTTP(response, request)
				result := struct {
					ContentType string `json:"content_type"`
					Count       int    `json:"count"`
					Fail        bool   `json:"fail"`
					Input       string `json:"input"`
					Status      int    `json:"status"`
					OutputType  string `json:"output_type"`
					Body        string `json:"body"`
				}{ct, count, fail, hex.EncodeToString(input), response.Code, response.Header().Get("Content-Type"), hex.EncodeToString(response.Body.Bytes())}
				if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
					panic(err)
				}
			}
		}
	}
}
