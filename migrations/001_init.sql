-- Schema of the sink (phase 7). Runs once, when the Postgres container starts with an empty
-- data directory (compose mounts this folder in /docker-entrypoint-initdb.d).

-- One row per transaction, written from topic `decisions`.
CREATE TABLE decisions (
    transaction_id uuid PRIMARY KEY, -- UUID v7: time ordered, so the index is appended to, not scattered
    card_id        text        NOT NULL,
    decision       text        NOT NULL, -- approved | suspicious
    rules          text[]      NOT NULL,
    processed_at   timestamptz NOT NULL
);

-- The one extra index: "what happened to this card lately". It is a random insert point for every
-- row (cards are not ordered), so it is the costly one: see the README before adding more.
CREATE INDEX decisions_card_time ON decisions (card_id, processed_at DESC);

-- One row per investigated (suspicious) transaction, written from topic `investigation-results`.
-- No foreign key to decisions: the two topics are read independently, so a result can reach
-- Postgres before its decision, and the row-level check would make the sink order-dependent.
CREATE TABLE investigations (
    transaction_id  uuid PRIMARY KEY,
    card_id         text             NOT NULL,
    score           double precision NOT NULL,
    verdict         text             NOT NULL,
    attempts        integer          NOT NULL,
    latency_ms      bigint           NOT NULL,
    investigated_at timestamptz      NOT NULL
);
