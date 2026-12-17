// Package streamio handles network flushing for streaming responses.
package streamio

import (
	"io"
	"net/http"
)

// Flush unwraps response wrappers and returns any underlying network flush error.
func Flush(writer io.Writer) error {
	for {
		switch value := writer.(type) {
		case interface{ FlushError() error }:
			return value.FlushError()
		case interface{ Unwrap() http.ResponseWriter }:
			writer = value.Unwrap()
		case http.ResponseWriter:
			return http.NewResponseController(value).Flush()
		default:
			return nil
		}
	}
}
