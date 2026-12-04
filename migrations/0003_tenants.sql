CREATE TABLE tenants (
    id TEXT PRIMARY KEY,
    key_hash TEXT NOT NULL UNIQUE,
    CHECK (id <> ''),
    CHECK (key_hash ~ '^[0-9a-f]{64}$')
);
