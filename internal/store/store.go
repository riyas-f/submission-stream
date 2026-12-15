// Package store holds all SQL for submissions.
package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"submissionapi/internal/submission"
)

// PageSize is the fixed number of submissions per page.
const PageSize = 10

const columns = `id, form_id, email, data, idempotency_key, created_at`

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Create stores a submission. If the idempotency key was used before, it
// stores nothing and returns the existing row with created = false.
//
// The database decides who wins: the UNIQUE constraint lets only one insert
// succeed even when identical requests arrive at the same moment. A check in
// Go ("select, then insert") would leave a gap between the two steps.
func (s *Store) Create(ctx context.Context, in submission.Input) (sub submission.Submission, created bool, err error) {
	row := s.pool.QueryRow(ctx, `
		INSERT INTO submissions (form_id, email, data, idempotency_key)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING `+columns,
		in.FormID, in.Email, []byte(in.Data), in.IdempotencyKey)

	sub, err = scan(row)
	if err == nil {
		return sub, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return sub, false, err
	}

	// No row came back, so the key already exists. The insert above waits for a
	// concurrent insert of the same key to commit, so the row is visible by now.
	row = s.pool.QueryRow(ctx,
		`SELECT `+columns+` FROM submissions WHERE idempotency_key = $1`, in.IdempotencyKey)
	sub, err = scan(row)
	return sub, false, err
}

// ListByForm returns one page of a form's submissions, newest first, and the
// total number of submissions for that form.
func (s *Store) ListByForm(ctx context.Context, formID string, page int64) ([]submission.Submission, int64, error) {
	var total int64
	err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM submissions WHERE form_id = $1`, formID).Scan(&total)
	if err != nil {
		return nil, 0, err
	}

	// id breaks ties between rows with the same created_at, so pages are stable.
	rows, err := s.pool.Query(ctx, `
		SELECT `+columns+`
		FROM submissions
		WHERE form_id = $1
		ORDER BY created_at DESC, id DESC
		LIMIT $2 OFFSET $3`,
		formID, PageSize, (page-1)*PageSize)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	// Start with an empty slice so the JSON is [] and not null.
	items := []submission.Submission{}
	for rows.Next() {
		sub, err := scan(rows)
		if err != nil {
			return nil, 0, err
		}
		items = append(items, sub)
	}
	return items, total, rows.Err()
}

// scan reads one row in the order of the columns constant.
func scan(row pgx.Row) (submission.Submission, error) {
	var sub submission.Submission
	var data []byte
	err := row.Scan(&sub.ID, &sub.FormID, &sub.Email, &data, &sub.IdempotencyKey, &sub.CreatedAt)
	sub.Data = data
	return sub, err
}
