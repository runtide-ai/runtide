-- SPDX-License-Identifier: Apache-2.0
-- Scope idempotency records to the authenticated principal as well as the
-- Workspace so two principals in one Workspace never replay or conflict on
-- each other's Idempotency-Key. Existing rows keep an empty scope key; new
-- writes supply a non-empty principal key. The column addition and default
-- stay expand-safe for rolling upgrades.

ALTER TABLE idempotency_keys
    ADD COLUMN principal_key text NOT NULL DEFAULT '';

ALTER TABLE idempotency_keys
    DROP CONSTRAINT idempotency_keys_pkey;

ALTER TABLE idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey
    PRIMARY KEY (workspace_id, principal_key, key, method, path);

COMMENT ON TABLE idempotency_keys IS
    'Workspace- and principal-scoped idempotency records; expired rows are pruned by a scheduled job (planned).';

COMMENT ON COLUMN idempotency_keys.principal_key IS
    'Stable authenticated-principal scope key; empty only for legacy rows from before migration 0070.';
