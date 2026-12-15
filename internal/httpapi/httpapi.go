// Package httpapi holds the HTTP routes and handlers.
package httpapi

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"

	"submissionapi/internal/store"
	"submissionapi/internal/submission"
)

// maxBodyBytes caps the request body so one client cannot send an endless body.
const maxBodyBytes = 1 << 20 // 1 MB

type handler struct {
	store *store.Store
}

// NewRouter returns the API routes. It uses the method + path patterns that
// the standard library mux supports since Go 1.22.
func NewRouter(st *store.Store) http.Handler {
	h := &handler{store: st}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.health)
	mux.HandleFunc("POST /submissions", h.createSubmission)
	mux.HandleFunc("GET /forms/{form_id}/submissions", h.listSubmissions)
	return mux
}

func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) createSubmission(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	var in submission.Input
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body is too large")
			return
		}
		writeError(w, http.StatusBadRequest, "request body must be valid JSON")
		return
	}
	if err := in.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	sub, created, err := h.store.Create(r.Context(), in)
	if err != nil {
		log.Printf("create submission: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	// 201 for a new row, 200 when the key was seen before and the existing row is returned.
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, sub)
}

type listResponse struct {
	Items   []submission.Submission `json:"items"`
	Page    int64                   `json:"page"`
	PerPage int                     `json:"per_page"`
	Total   int64                   `json:"total"`
}

func (h *handler) listSubmissions(w http.ResponseWriter, r *http.Request) {
	formID := r.PathValue("form_id")

	page := int64(1)
	if p := r.URL.Query().Get("page"); p != "" {
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "page must be a whole number, 1 or higher")
			return
		}
		page = n
	}

	items, total, err := h.store.ListByForm(r.Context(), formID, page)
	if err != nil {
		log.Printf("list submissions: %v", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, listResponse{Items: items, Page: page, PerPage: store.PageSize, Total: total})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
