-- +goose Up
-- Os arquivos de entrada dos lotes (ADR 0007). O conteúdo fica no banco, exatamente
-- como chegou: o limite de 10 MB não justifica um object storage, que seria uma
-- dependência nova.
CREATE TABLE files (
    id         text        PRIMARY KEY,
    -- Cada arquivo pertence a uma chave, e só ela o enxerga.
    api_key_id bigint      NOT NULL REFERENCES api_keys (id),
    filename   text        NOT NULL,
    purpose    text        NOT NULL,
    bytes      integer     NOT NULL CHECK (bytes > 0),
    content    bytea       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE files;
