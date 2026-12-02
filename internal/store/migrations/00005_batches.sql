-- +goose Up
-- NULL é "use o padrão da config", como nos limites por minuto (migration 2).
ALTER TABLE api_keys
    ADD COLUMN batch_lines_per_day      integer CHECK (batch_lines_per_day > 0),
    ADD COLUMN batch_max_tokens_per_line integer CHECK (batch_max_tokens_per_line > 0);

CREATE TABLE batches (
    id                text        PRIMARY KEY,
    api_key_id        bigint      NOT NULL REFERENCES api_keys (id),
    input_file_id     text        NOT NULL REFERENCES files (id),
    endpoint          text        NOT NULL,
    completion_window text        NOT NULL,
    status            text        NOT NULL CHECK (status IN
        ('in_progress', 'completed', 'failed', 'expired', 'cancelling', 'cancelled')),
    total_lines       integer     NOT NULL CHECK (total_lines > 0),
    created_at        timestamptz NOT NULL DEFAULT now(),
    expires_at        timestamptz NOT NULL
);

-- A cota diária soma os lotes de uma chave desde o começo do dia (ADR 0007).
CREATE INDEX batches_key_time ON batches (api_key_id, created_at);

CREATE TABLE batch_lines (
    batch_id   text    NOT NULL REFERENCES batches (id),
    -- A posição no arquivo de entrada: é a ordem da saída, qualquer que seja a ordem
    -- em que as linhas terminem.
    line_index integer NOT NULL CHECK (line_index >= 0),
    id         text    NOT NULL UNIQUE,
    custom_id  text    NOT NULL,
    -- bytea, e não jsonb: jsonb reordena as chaves.
    body       bytea   NOT NULL,
    status     text    NOT NULL DEFAULT 'pending' CHECK (status IN
        ('pending', 'running', 'completed', 'failed')),
    attempts   integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    PRIMARY KEY (batch_id, line_index),
    UNIQUE (batch_id, custom_id)
);

-- +goose Down
DROP TABLE batch_lines;
DROP TABLE batches;
ALTER TABLE api_keys
    DROP COLUMN batch_lines_per_day,
    DROP COLUMN batch_max_tokens_per_line;
