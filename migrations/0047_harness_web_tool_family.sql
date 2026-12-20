-- SPDX-License-Identifier: Apache-2.0

-- Server-executed web tools (web_fetch, web_search) are tracked as their own
-- harness tool-call family so worker claim fencing and user.tool_result
-- validation can never match or settle them.
ALTER TABLE harness_tool_calls
    DROP CONSTRAINT IF EXISTS harness_tool_calls_family_check;
ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_family_check
    CHECK (family IN ('builtin', 'custom', 'mcp', 'web'));
