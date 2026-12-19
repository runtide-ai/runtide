-- SPDX-License-Identifier: Apache-2.0
-- Single-flight refresh lease for mcp_oauth vault credentials.
ALTER TABLE credentials
    ADD COLUMN oauth_refresh_lease_owner text,
    ADD COLUMN oauth_refresh_lease_expires_at timestamptz;
