BEGIN;

CREATE TABLE staff_users (
    staff_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL
);

CREATE TABLE staff_store_access (
    staff_id BIGINT NOT NULL REFERENCES staff_users (staff_id),
    store_id TEXT NOT NULL REFERENCES stores (store_id),
    PRIMARY KEY (staff_id, store_id)
);

COMMIT;
