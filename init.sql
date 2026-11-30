BEGIN;

CREATE TABLE stores (
    store_id TEXT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE products (
    sku TEXT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE inventory (
    store_id TEXT REFERENCES stores (store_id),
    sku TEXT REFERENCES products (sku),
    quantity INTEGER NOT NULL CHECK (quantity >= 0),
    PRIMARY KEY (store_id, sku)
);

INSERT INTO stores (store_id, name)
VALUES ('STORE001', '강남점');

INSERT INTO products (sku, name)
VALUES
    ('SKU001', '수분 크림'),
    ('SKU002', '선크림');

INSERT INTO inventory (store_id, sku, quantity)
VALUES
    ('STORE001', 'SKU001', 12),
    ('STORE001', 'SKU002', 0);

COMMIT;