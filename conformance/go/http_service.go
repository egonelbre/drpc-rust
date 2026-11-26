package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"strings"

	"storj.io/drpc"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpchttp"
	"storj.io/drpc/drpcmetadata"
)

type httpServiceHandler struct{}

func (httpServiceHandler) HandleRPC(stream drpc.Stream, path string) error {
	if path != "/echo" && path != "/meta" && path != "/error" {
		return drpcerr.WithCode(errors.New("unknown RPC"), 12)
	}
	var input []byte
	if err := stream.MsgRecv(&input, httpFrameEncoding{}); err != nil {
		return err
	}
	switch path {
	case "/meta":
		values := map[string]string{}
		metadata, _ := drpcmetadata.Get(stream.Context())
		for key, value := range metadata {
			values[hex.EncodeToString([]byte(key))] = hex.EncodeToString([]byte(value))
		}
		var err error
		input, err = json.Marshal(values)
		if err != nil {
			return err
		}
	case "/error":
		return drpcerr.WithCode(errors.New("failure"), 7)
	}
	return stream.MsgSend(&input, httpFrameEncoding{})
}
func httpServiceVectors() {
	for _, ct := range []string{"", "application/proto", "application/json", "application/protobuf", "application/json; charset=utf-8", "application/grpc-web+proto", "application/grpc-web+json", "application/grpc-web-text+proto", "application/grpc-web-text+json"} {
		for _, route := range []string{"/%65cho?query=yes", "/meta", "/error", "/missing"} {
			for _, malformed := range []bool{false, true} {
				input := []byte("payload")
				if strings.HasPrefix(ct, "application/grpc-web") {
					frame := make([]byte, 5, 5+len(input))
					binary.BigEndian.PutUint32(frame[1:], uint32(len(input)))
					input = append(frame, input...)
					if strings.Contains(ct, "-text") {
						input = []byte(base64.StdEncoding.EncodeToString(input))
					}
				}
				entries := []string{"key+=first", "key+=last%3Dvalue", "%FF=%00"}
				if malformed {
					entries = append(entries, "bad=%GG")
				}
				request := httptest.NewRequest("GET", route, bytes.NewReader(input))
				request.Header.Set("Content-Type", ct)
				for _, entry := range entries {
					request.Header.Add("X-Drpc-Metadata", entry)
				}
				response := httptest.NewRecorder()
				drpchttp.New(httpServiceHandler{}).ServeHTTP(response, request)
				result := struct {
					ContentType string   `json:"content_type"`
					Path        string   `json:"path"`
					Input       string   `json:"input"`
					Metadata    []string `json:"metadata"`
					Status      int      `json:"status"`
					OutputType  string   `json:"output_type"`
					Body        string   `json:"body"`
				}{ct, route, hex.EncodeToString(input), entries, response.Code, response.Header().Get("Content-Type"), hex.EncodeToString(response.Body.Bytes())}
				if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
					panic(err)
				}
			}
		}
	}
}
