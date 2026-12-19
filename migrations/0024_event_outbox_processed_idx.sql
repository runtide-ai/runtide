-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports processed-outbox retention cleanup ordering by (processed_at, id)
-- without scanning the pending partial index.
CREATE INDEX CONCURRENTLY event_outbox_processed_idx
    ON event_outbox (processed_at, id)
    WHERE processed_at IS NOT NULL;
