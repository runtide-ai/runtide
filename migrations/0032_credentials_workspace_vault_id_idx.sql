-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports paginated credential listing by id within a vault.
CREATE INDEX CONCURRENTLY credentials_workspace_vault_id_idx
    ON credentials (workspace_id, vault_id, id);
