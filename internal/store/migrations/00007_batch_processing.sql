-- +goose Up
ALTER TABLE batches
    ADD COLUMN completed_at timestamptz,
    ADD COLUMN expired_at   timestamptz;

ALTER TABLE batch_lines
    -- Quantas vezes a linha foi encontrada em execução sem fechar: a chamada pode ter
    -- sido cobrada, e ninguém registrou. Separado de attempts, que também conta as
    -- tentativas que falharam de forma conhecida.
    ADD COLUMN unclosed_attempts integer NOT NULL DEFAULT 0,
    -- O corpo da resposta como será entregue, em bytes prontos.
    ADD COLUMN response      bytea,
    ADD COLUMN error_code    text,
    ADD COLUMN error_message text;

-- Cada fechamento pergunta se sobrou linha aberta no lote.
CREATE INDEX batch_lines_open ON batch_lines (batch_id) WHERE status IN ('pending', 'running');

-- A busca periódica dos lotes vencidos.
CREATE INDEX batches_open ON batches (expires_at) WHERE status IN ('in_progress', 'cancelling');

-- +goose Down
DROP INDEX batches_open;
DROP INDEX batch_lines_open;
ALTER TABLE batch_lines
    DROP COLUMN unclosed_attempts,
    DROP COLUMN response,
    DROP COLUMN error_code,
    DROP COLUMN error_message;
ALTER TABLE batches
    DROP COLUMN completed_at,
    DROP COLUMN expired_at;
