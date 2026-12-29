-- SPDX-License-Identifier: Apache-2.0

-- Deployments reference an environment and an agent from the same workspace.
--
-- These composite foreign keys follow the 0011 workspace referential
-- integrity pattern and are marked NOT VALID so historical rows left behind
-- by earlier parent deletions do not fail the migration. PostgreSQL enforces
-- both constraints for every new insert or update, and deleting a referenced
-- environment or agent is rejected rather than leaving a deployment dangling.

ALTER TABLE deployments
    ADD CONSTRAINT deployments_workspace_environment_fk
    FOREIGN KEY (workspace_id, environment_id)
    REFERENCES environments (workspace_id, id)
    NOT VALID;

ALTER TABLE deployments
    ADD CONSTRAINT deployments_workspace_agent_fk
    FOREIGN KEY (workspace_id, agent_id)
    REFERENCES agents (workspace_id, id)
    NOT VALID;
