CREATE TABLE settlement.settlements (
    id uuid PRIMARY KEY,
    saga_id uuid NOT NULL UNIQUE,
    barcode varchar(44) NOT NULL CHECK (barcode ~ '^[0-9]{44}$'),
    amount numeric(19,2) NOT NULL CHECK (amount > 0),
    status text NOT NULL CHECK (status IN ('PROCESSING','SETTLED','FAILED')),
    failure_reason text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    settled_at timestamptz,
    CHECK ((status='SETTLED') = (settled_at IS NOT NULL)),
    CHECK ((status='FAILED') = (failure_reason IS NOT NULL))
);

CREATE TABLE settlement.processed_messages (
    message_id uuid PRIMARY KEY,
    saga_id uuid NOT NULL,
    message_type text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    outcome text NOT NULL
);

CREATE TABLE settlement.outbox_events (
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
CREATE INDEX ON settlement.outbox_events (status, next_attempt_at, created_at);
CREATE INDEX ON settlement.outbox_events (saga_id, event_type);
