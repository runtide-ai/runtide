-- SPDX-License-Identifier: Apache-2.0

-- Monotonic skill version counter so deleted versions are never reused.
ALTER TABLE skills
    ADD COLUMN next_version integer NOT NULL DEFAULT 0;

UPDATE skills
SET next_version = COALESCE(
    (SELECT MAX(version::integer) FROM skill_versions WHERE skill_id = skills.id),
    0
);

-- Redacted memory versions must not expose their path.
ALTER TABLE memory_versions
    ALTER COLUMN path DROP NOT NULL;

-- Deleting a memory store removes its version history.
DELETE FROM memory_versions
WHERE memory_store_id NOT IN (SELECT id FROM memory_stores);

ALTER TABLE memory_versions
    ADD CONSTRAINT memory_versions_store_fk
    FOREIGN KEY (memory_store_id) REFERENCES memory_stores(id) ON DELETE CASCADE;
