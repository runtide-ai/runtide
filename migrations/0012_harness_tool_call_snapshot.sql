-- SPDX-License-Identifier: Apache-2.0

-- Digest of the agent snapshot when an MCP confirmation was requested. Stored
-- outside event payloads so canonical wire events keep their exact schema.
ALTER TABLE harness_tool_calls
    ADD COLUMN mcp_snapshot_sha256 text;
