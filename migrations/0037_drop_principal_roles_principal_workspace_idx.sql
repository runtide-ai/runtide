-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on principal_roles: covered by principal_roles_pkey.
DROP INDEX CONCURRENTLY IF EXISTS principal_roles_principal_workspace_idx;
