-- +goose Up
-- Um registro por resposta atendida. O event_id, gerado no gateway, é a chave: é o
-- que torna o worker idempotente, com ON CONFLICT DO NOTHING, quando uma mensagem
-- chega duas vezes.
CREATE TABLE usage_events (
    event_id          text        PRIMARY KEY,
    created_at        timestamptz NOT NULL,
    request_id        text        NOT NULL,
    -- Chaves são revogadas, e não apagadas (migration 1), então a referência sempre
    -- existe.
    api_key_id        bigint      NOT NULL REFERENCES api_keys (id),
    logical_model     text        NOT NULL,
    provider          text        NOT NULL,
    model             text        NOT NULL,
    prompt_tokens     integer     NOT NULL CHECK (prompt_tokens >= 0),
    completion_tokens integer     NOT NULL CHECK (completion_tokens >= 0),
    cost_picodollars  bigint      NOT NULL CHECK (cost_picodollars >= 0),
    cached            boolean     NOT NULL,
    -- A diferença para created_at é o atraso da fila, do pedido até a gravação.
    recorded_at       timestamptz NOT NULL DEFAULT now()
);

-- A consulta que a tabela existe para responder: quanto uma chave gastou num período.
CREATE INDEX usage_events_key_time ON usage_events (api_key_id, created_at);

-- A contingência do ADR 0006: eventos que não chegaram ao broker. O evento vai
-- inteiro, porque a drenagem o republica como veio. A chave evita duas linhas para o
-- mesmo evento derramado duas vezes.
CREATE TABLE usage_outbox (
    event_id   text        PRIMARY KEY,
    payload    jsonb       NOT NULL,
    spilled_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE usage_outbox;
DROP TABLE usage_events;
