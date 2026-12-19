-- SPDX-License-Identifier: Apache-2.0

-- Redacted memory versions from before migration 0004 must not expose paths.
UPDATE memory_versions
SET path = NULL
WHERE redacted_at IS NOT NULL
  AND path IS NOT NULL;
