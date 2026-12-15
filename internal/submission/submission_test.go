package submission

import (
	"encoding/json"
	"testing"
)

func TestInputValidate(t *testing.T) {
	tests := []struct {
		name    string
		in      Input
		wantErr string
	}{
		{"valid", Input{FormID: "contact", Email: "a@b.com", IdempotencyKey: "k1", Data: json.RawMessage(`{"n":1}`)}, ""},
		{"missing data defaults to {}", Input{FormID: "contact", Email: "a@b.com", IdempotencyKey: "k1"}, ""},
		{"null data defaults to {}", Input{FormID: "contact", Email: "a@b.com", IdempotencyKey: "k1", Data: json.RawMessage(`null`)}, ""},
		{"empty form_id", Input{FormID: "  ", Email: "a@b.com", IdempotencyKey: "k1"}, "form_id is required"},
		{"empty email", Input{FormID: "contact", Email: "", IdempotencyKey: "k1"}, "email is invalid"},
		{"email without @", Input{FormID: "contact", Email: "not-an-email", IdempotencyKey: "k1"}, "email is invalid"},
		{"email with display name", Input{FormID: "contact", Email: "John <a@b.com>", IdempotencyKey: "k1"}, "email is invalid"},
		{"empty idempotency_key", Input{FormID: "contact", Email: "a@b.com", IdempotencyKey: ""}, "idempotency_key is required"},
		{"data is an array", Input{FormID: "contact", Email: "a@b.com", IdempotencyKey: "k1", Data: json.RawMessage(`[1]`)}, "data must be a JSON object"},
		{"data is a string", Input{FormID: "contact", Email: "a@b.com", IdempotencyKey: "k1", Data: json.RawMessage(`"x"`)}, "data must be a JSON object"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.in.Validate()
			got := ""
			if err != nil {
				got = err.Error()
			}
			if got != tt.wantErr {
				t.Fatalf("error = %q, want %q", got, tt.wantErr)
			}
			if err == nil && len(tt.in.Data) == 0 {
				t.Fatal("data should never be empty after a successful Validate")
			}
		})
	}
}
