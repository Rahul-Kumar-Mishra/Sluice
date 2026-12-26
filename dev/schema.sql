-- Sample table for local testing.
CREATE TABLE IF NOT EXISTS orders (
    id         BIGINT PRIMARY KEY,
    amount     DECIMAL(12, 2) NOT NULL,
    status     VARCHAR(32)    NOT NULL DEFAULT 'CREATED',
    updated_at TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
