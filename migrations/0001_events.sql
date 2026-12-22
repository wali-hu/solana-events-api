-- SPEC §1 (+ R25 batch_index). Requires Postgres >= 15 for UNIQUE NULLS NOT DISTINCT.
CREATE TABLE events (
    id           BIGSERIAL     PRIMARY KEY,
    signature    TEXT          NOT NULL,
    slot         BIGINT        NOT NULL,
    block_time   TIMESTAMPTZ   NULL,
    ix_index     SMALLINT      NOT NULL,
    inner_index  SMALLINT      NULL,
    batch_index  SMALLINT      NULL,
    kind         TEXT          NOT NULL CHECK (kind IN ('transfer', 'burn')),
    mint         TEXT          NOT NULL,
    amount       NUMERIC(20,0) NOT NULL CHECK (amount >= 0 AND amount <= 18446744073709551615),
    decimals     SMALLINT      NULL,
    source       TEXT          NOT NULL,
    destination  TEXT          NULL,
    authority    TEXT          NULL,
    inserted_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT events_uniq UNIQUE NULLS NOT DISTINCT (signature, ix_index, inner_index, batch_index)
);

CREATE INDEX events_mint_id_idx ON events (mint, id DESC);
CREATE INDEX events_kind_id_idx ON events (kind, id DESC);
CREATE INDEX events_signature_idx ON events (signature);
