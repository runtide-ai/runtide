-- SPDX-License-Identifier: Apache-2.0

-- A memory store can be attached at most once per session. Remove any
-- duplicates created before this constraint, keeping the earliest attachment.
DELETE FROM session_resources a
USING session_resources b
WHERE a.session_id = b.session_id
  AND b.session_id = a.session_id
  AND a.type = 'memory_store'
  AND b.type = 'memory_store'
  AND a.memory_store_id = b.memory_store_id
  AND (a.created_at, a.id) > (b.created_at, b.id);

CREATE UNIQUE INDEX session_resources_session_memory_unique
    ON session_resources (session_id, memory_store_id)
    WHERE type = 'memory_store';
