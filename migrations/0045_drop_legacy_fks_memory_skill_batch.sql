-- SPDX-License-Identifier: Apache-2.0

-- Batch 3 of 4: legacy single-column memory/skill foreign keys strictly
-- covered by composite workspace foreign keys (identical ON DELETE CASCADE).
ALTER TABLE memories
    DROP CONSTRAINT IF EXISTS memories_memory_store_id_fkey;
ALTER TABLE memory_versions
    DROP CONSTRAINT IF EXISTS memory_versions_store_fk;
ALTER TABLE skill_versions
    DROP CONSTRAINT IF EXISTS skill_versions_skill_id_fkey;
