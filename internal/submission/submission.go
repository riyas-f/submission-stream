// Package submission holds the submission model and its input validation.
package submission

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/mail"
	"strings"
	"time"
)

// Submission is one stored row, and also the JSON the API returns.
type Submission struct {
	ID             int64           `json:"id"`
	FormID         string          `json:"form_id"`
	Email          string          `json:"email"`
	Data           json.RawMessage `json:"data"`
	IdempotencyKey string          `json:"idempotency_key"`
	CreatedAt      time.Time       `json:"created_at"`
}

// Input is the JSON body of POST /submissions.
type Input struct {
	FormID         string          `json:"form_id"`
	Email          string          `json:"email"`
	Data           json.RawMessage `json:"data"`
	IdempotencyKey string          `json:"idempotency_key"`
}

// Validate checks the input and fills in the default for data.
// The returned error message is safe to show to the client.
func (in *Input) Validate() error {
	if strings.TrimSpace(in.FormID) == "" {
		return errors.New("form_id is required")
	}
	if !validEmail(in.Email) {
		return errors.New("email is invalid")
	}
	// Without a key there is nothing to detect a repeat by, so it is required.
	if strings.TrimSpace(in.IdempotencyKey) == "" {
		return errors.New("idempotency_key is required")
	}

	data := bytes.TrimSpace(in.Data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		in.Data = json.RawMessage("{}")
	} else if data[0] != '{' {
		// The decoder already checked it is valid JSON, so the first byte tells the type.
		return errors.New("data must be a JSON object")
	}
	return nil
}

func validEmail(s string) bool {
	addr, err := mail.ParseAddress(s)
	if err != nil {
		return false
	}
	// ParseAddress also accepts `Name <a@b.com>`. Only a bare address is allowed here.
	return addr.Address == s
}
