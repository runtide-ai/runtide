-- SPDX-License-Identifier: Apache-2.0

-- Idempotency records for write endpoints accepting `Idempotency-Key`.
--
-- A replayed request with the same key, method, path, and request hash returns
-- the stored response instead of re-executing. Rows expire after 24 hours and
-- are swept by the server.
CREATE TABLE idempotency_keys (
    key text NOT NULL,
    method text NOT NULL,
    path text NOT NULL,
    request_hash bytea NOT NULL,
    status_code smallint NOT NULL,
    response_body jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (key, method, path)
);

CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);
