CREATE TABLE staff_sessions (
    token_hash BYTEA PRIMARY KEY,
    staff_id BIGINT NOT NULL REFERENCES staff_users (staff_id),
    expires_at TIMESTAMPTZ NOT NULL
);
