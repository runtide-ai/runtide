-- SPDX-License-Identifier: Apache-2.0
-- Persist replay-safe response headers (for example Retry-After) with idempotent responses.

ALTER TABLE idempotency_keys
    ADD COLUMN response_headers jsonb NOT NULL DEFAULT '{}'::jsonb;
