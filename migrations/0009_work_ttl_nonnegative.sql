-- SPDX-License-Identifier: Apache-2.0

ALTER TABLE environment_work
    DROP CONSTRAINT IF EXISTS environment_work_heartbeat_ttl_seconds_check;
ALTER TABLE environment_work
    ADD CONSTRAINT environment_work_heartbeat_ttl_seconds_check
    CHECK (heartbeat_ttl_seconds >= 0);
