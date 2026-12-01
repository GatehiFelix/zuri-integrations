ALTER TABLE zuri_integrations.integration_agent_state
  ADD COLUMN status VARCHAR(16) NULL AFTER paused;