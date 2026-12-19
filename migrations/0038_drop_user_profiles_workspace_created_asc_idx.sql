-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on user_profiles: covered by user_profiles_workspace_created_desc_idx (reverse scan).
DROP INDEX CONCURRENTLY IF EXISTS user_profiles_workspace_created_asc_idx;
