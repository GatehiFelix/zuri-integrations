-- Multi-source AMI (second PBX = webphone box). Run as an ADMIN user, ONCE, BEFORE deploying the new agentWatcher.js.
-- MariaDB 5.5 safe: no IF NOT EXISTS on ADD COLUMN, so do not re-run step 1.
USE zuri_integrations;

-- 1) agent state is now keyed per PBX. Existing rows become server_id = 'main'.
ALTER TABLE integration_agent_state
  ADD COLUMN server_id VARCHAR(16) NOT NULL DEFAULT 'main' AFTER product_id,
  DROP PRIMARY KEY,
  ADD PRIMARY KEY (product_id, server_id, location);

-- 2) queue -> tenant map for every PBX that is NOT 'main' (main uses queue id = product_id).
--    agent_events = 1 : this queue drives agent.* events. Keep it 1 on ONE queue per tenant per PBX
--    (webphone agents sit in both 1000 and 60000, so 1000 emits and 60000 stays 0).
CREATE TABLE IF NOT EXISTS integration_queue_map (
  server_id    VARCHAR(16)  NOT NULL,
  queue        VARCHAR(32)  NOT NULL,
  product_id   BIGINT UNSIGNED NOT NULL,
  agent_events TINYINT(1)   NOT NULL DEFAULT 1,
  PRIMARY KEY (server_id, queue)
) ENGINE=InnoDB;

-- !! CHECK product_id before running: 6000 is only a placeholder for the test tenant !!
INSERT INTO integration_queue_map (server_id, queue, product_id, agent_events) VALUES
  ('webphone', '1000',  6000, 1),
  ('webphone', '60000', 6000, 0);

-- 3) grants (service host as the DB sees it)
GRANT SELECT ON zuri_integrations.integration_queue_map TO 'zuri_integ'@'192.168.200.55';
FLUSH PRIVILEGES;

-- 4) fold into sql/schema.sql for fresh installs:
--    integration_agent_state gets: status VARCHAR(16) NULL AFTER paused (missing in schema.sql today),
--    server_id VARCHAR(16) NOT NULL DEFAULT 'main', PRIMARY KEY (product_id, server_id, location),
--    plus the integration_queue_map table above.

-- Verify
SHOW COLUMNS FROM integration_agent_state;
SELECT * FROM integration_queue_map;