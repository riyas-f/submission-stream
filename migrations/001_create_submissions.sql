-- One row per unique idempotency_key. The UNIQUE constraint is what blocks duplicates.
CREATE TABLE IF NOT EXISTS submissions (
    id              BIGSERIAL PRIMARY KEY,
    form_id         TEXT      NOT NULL,
    email           TEXT      NOT NULL,
    data            JSONB     NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key TEXT      NOT NULL UNIQUE,
    created_at      TIMESTAMP NOT NULL DEFAULT now()
);

-- Serves "submissions of one form, newest first". id breaks ties so pages are stable.
CREATE INDEX IF NOT EXISTS submissions_form_created_idx
    ON submissions (form_id, created_at DESC, id DESC);
