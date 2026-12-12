// Package httpx holds the JSON conventions shared by every controller.
package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
)

// MaxBody bounds request bodies.
const MaxBody = 32 << 20

// Error writes {"error": msg}.
func Error(c *gin.Context, status int, msg string) {
	c.AbortWithStatusJSON(status, gin.H{"error": msg})
}

// ReadBody reads a non-empty request body of at most MaxBody bytes.
func ReadBody(c *gin.Context) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, MaxBody))
	if err != nil {
		return nil, fmt.Errorf("request body is too large or unreadable (limit %d bytes)", MaxBody)
	}
	if len(body) == 0 {
		return nil, errors.New("request body is empty, expected a JSON object")
	}
	return body, nil
}

// DecodeJSON reads the body strictly into v, returning a message a client can act on.
func DecodeJSON(c *gin.Context, v any) error {
	body, err := ReadBody(c)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, v); err != nil {
		var se *json.SyntaxError
		var te *json.UnmarshalTypeError
		switch {
		case errors.As(err, &se):
			return fmt.Errorf("malformed JSON at byte %d: %v", se.Offset, err)
		case errors.As(err, &te):
			return fmt.Errorf("field %q must be %s, got JSON %s", te.Field, te.Type.String(), te.Value)
		default:
			return fmt.Errorf("malformed JSON: %v", err)
		}
	}
	return nil
}
