CREATE TABLE payment.payments (
    id uuid PRIMARY KEY,
    account_id uuid NOT NULL,
    normalized_code varchar(48) NOT NULL CHECK (normalized_code ~ '^([0-9]{44}|[0-9]{47,48})$'),
    barcode varchar(44) CHECK (barcode ~ '^[0-9]{44}$'),
    amount numeric(19,2) CHECK (amount > 0),
    idempotency_key varchar(255) NOT NULL UNIQUE CHECK (length(idempotency_key) > 0),
    request_hash varchar(64) NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((barcode IS NULL) = (amount IS NULL))
);

CREATE TABLE payment.saga_instances (
    id uuid PRIMARY KEY,
    payment_id uuid NOT NULL UNIQUE REFERENCES payment.payments,
    status text NOT NULL CHECK (status IN ('RECEBIDO','VALIDADO','SALDO_RESERVADO','LIQUIDACAO_ENVIADA',
        'LIQUIDADO','CONCLUIDO','REJEITADO','COMPENSANDO','COMPENSADO')),
    current_step int NOT NULL CHECK (current_step BETWEEN 1 AND 5),
    failure_reason text,
    reservation_id uuid,
    settlement_id uuid,
    version bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payment.saga_steps (
    id uuid PRIMARY KEY,
    saga_id uuid NOT NULL REFERENCES payment.saga_instances,
    step_number int NOT NULL CHECK (step_number BETWEEN 1 AND 5),
    step_name text NOT NULL,
    status text NOT NULL CHECK (status IN ('PENDENTE','EXECUTANDO','SUCESSO','FALHA')),
    attempts int NOT NULL DEFAULT 0,
    failure_reason text,
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    deadline_at timestamptz,
    next_attempt_at timestamptz,
    reconciliation_required boolean NOT NULL DEFAULT false,
    recovery_required boolean NOT NULL DEFAULT false,
    UNIQUE (saga_id, step_number)
);

CREATE TABLE payment.saga_transitions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    saga_id uuid NOT NULL REFERENCES payment.saga_instances,
    category text NOT NULL CHECK (category IN ('SAGA','STEP')),
    step_number int,
    previous_status text,
    new_status text NOT NULL,
    event_type text NOT NULL,
    reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON payment.saga_transitions (saga_id, id);

CREATE TABLE payment.processed_messages (
    message_id uuid PRIMARY KEY,
    saga_id uuid NOT NULL REFERENCES payment.saga_instances,
    message_type text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payment.outbox_events (
    id uuid PRIMARY KEY,
    saga_id uuid NOT NULL REFERENCES payment.saga_instances,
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
CREATE INDEX ON payment.outbox_events (status, next_attempt_at, created_at);
CREATE INDEX ON payment.outbox_events (saga_id, event_type);
