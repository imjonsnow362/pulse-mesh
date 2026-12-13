CREATE TABLE orders (
    order_id     VARCHAR(64)    PRIMARY KEY,
    customer_id  VARCHAR(100),
    amount       NUMERIC(14, 2) NOT NULL,
    currency     VARCHAR(3),
    status       VARCHAR(16)    NOT NULL,
    partition_no INTEGER        NOT NULL,
    created_at   TIMESTAMP WITH TIME ZONE NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX orders_processed_at ON orders (processed_at);

CREATE TABLE dead_letters (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id     VARCHAR(64),
    partition_no INTEGER       NOT NULL,
    reason       VARCHAR(200),
    error        VARCHAR(1000),
    attempts     INTEGER       NOT NULL,
    payload      VARCHAR(4000),
    failed_at    TIMESTAMP WITH TIME ZONE NOT NULL
);
