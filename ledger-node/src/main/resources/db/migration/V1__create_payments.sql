CREATE TABLE payments (
    transaction_id  VARCHAR(36)    PRIMARY KEY,
    merchant_id     VARCHAR(255)   NOT NULL,
    amount          NUMERIC(19,4)  NOT NULL,
    currency        VARCHAR(3)     NOT NULL,
    idempotency_key VARCHAR(255)   UNIQUE NOT NULL,
    status          VARCHAR(20)    NOT NULL,
    created_at      TIMESTAMP      NOT NULL,
    updated_at      TIMESTAMP      NOT NULL
);

CREATE INDEX idx_payments_idempotency_key ON payments(idempotency_key);
CREATE INDEX idx_payments_merchant_id     ON payments(merchant_id);
