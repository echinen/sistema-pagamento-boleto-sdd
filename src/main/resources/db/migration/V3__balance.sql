CREATE TABLE balance.accounts (
    id uuid PRIMARY KEY,
    available_balance numeric(19,2) NOT NULL CHECK (available_balance >= 0),
    reserved_balance numeric(19,2) NOT NULL DEFAULT 0 CHECK (reserved_balance >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO balance.accounts(id,available_balance) VALUES
    ('12b2d3e4-1234-4567-8901-123456789012',1000.00),
    ('12b2d3e4-1234-4567-8901-123456789013',50.00);

CREATE TABLE balance.reservations (
    id uuid PRIMARY KEY,
    account_id uuid NOT NULL REFERENCES balance.accounts,
    saga_id uuid NOT NULL UNIQUE,
    amount numeric(19,2) NOT NULL CHECK (amount > 0),
    status text NOT NULL CHECK (status IN ('RESERVED','CONFIRMED','RELEASED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE balance.processed_messages (
    message_id uuid PRIMARY KEY,
    saga_id uuid NOT NULL,
    message_type text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    request jsonb NOT NULL,
    original_request boolean NOT NULL,
    outcome text,
    reason text,
    reservation_id uuid REFERENCES balance.reservations
);
-- Keep the first decision even when there is no reservation (business rejection).
CREATE UNIQUE INDEX original_reserve_per_saga ON balance.processed_messages(saga_id)
    WHERE original_request AND message_type='ReserveBalance';

CREATE TABLE balance.outbox_events (
    id uuid PRIMARY KEY,
    saga_id uuid NOT NULL,
    event_type text NOT NULL,
    topic text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','PUBLISHED','SUSPENDED')),
    attempts int NOT NULL DEFAULT 0,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    next_attempt_at timestamptz DEFAULT now()
);
CREATE INDEX ON balance.outbox_events (status, next_attempt_at, created_at);
CREATE INDEX ON balance.outbox_events (saga_id, event_type);
