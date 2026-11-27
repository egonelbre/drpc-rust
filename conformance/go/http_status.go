package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"

	"storj.io/drpc"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpchttp"
)

type httpNamedError struct{ code, message string }

func (e httpNamedError) Error() string { return e.message }
func (e httpNamedError) Code() string  { return e.code }

type httpErrorHandler struct{ err error }

func (h httpErrorHandler) HandleRPC(drpc.Stream, string) error { return h.err }
func httpStatusVectors() {
	type failure struct {
		code    uint64
		name    *string
		message string
	}
	cases := []failure{}
	for _, code := range []uint64{0, 1, 12, ^uint64(0)} {
		cases = append(cases, failure{code: code, message: "failure"})
	}
	for _, name := range []string{"canceled", "unknown", "invalid_argument", "malformed", "deadline_exceeded", "not_found", "bad_route", "already_exists", "permission_denied", "unauthenticated", "resource_exhausted", "failed_precondition", "aborted", "out_of_range", "unimplemented", "internal", "unavailable", "dataloss", "custom", "", " \r\n\tcustom\ncode\t ", "\xff\xe2\x82", "custom\u2028<&"} {
		name := name // Retain a distinct value under the module's Go 1.19 loop semantics.
		cases = append(cases, failure{code: 12, name: &name, message: "failure"})
	}
	messages := []string{"", " \r\n\tx\r\ny\t ", "\v\ffailure\v\f", "\x00\x01\b\t\n\f\r\x1f", "<>&\"\\", "é😀\u2028\u2029�", "\xff", "\xf0\x80\x80", "\xe2\x82", "\xed\xa0\x80", "valid\xfftail"}
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	messages = append(messages, string(all))
	for _, message := range messages {
		cases = append(cases, failure{message: message})
	}
	for _, c := range cases {
		var err error = errors.New(c.message)
		if c.name != nil {
			err = httpNamedError{*c.name, c.message}
		}
		err = drpcerr.WithCode(err, c.code)
		for _, ct := range []string{"application/proto", "application/grpc-web+proto", "application/grpc-web-text+proto"} {
			request := httptest.NewRequest("POST", "/error", nil)
			request.Header.Set("Content-Type", ct)
			response := httptest.NewRecorder()
			drpchttp.New(httpErrorHandler{err}).ServeHTTP(response, request)
			var encodedName *string
			if c.name != nil {
				value := hex.EncodeToString([]byte(*c.name))
				encodedName = &value
			}
			result := struct {
				Code       uint64  `json:"code"`
				Name       *string `json:"name"`
				Message    string  `json:"message"`
				InputType  string  `json:"input_type"`
				OutputType string  `json:"output_type"`
				Status     int     `json:"status"`
				Body       string  `json:"body"`
			}{c.code, encodedName, hex.EncodeToString([]byte(c.message)), ct, response.Header().Get("Content-Type"), response.Code, hex.EncodeToString(response.Body.Bytes())}
			if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
				panic(err)
			}
		}
	}
}
