-- run once as admin on the integration DB (.250), BEFORE deploying the code
USE zuri_integrations;
CREATE TABLE integration_ext_map (
  server_id  VARCHAR(16) NOT NULL,
  ext        VARCHAR(16) NOT NULL,
  product_id INT NOT NULL,
  PRIMARY KEY (server_id, ext)
);
INSERT INTO integration_ext_map VALUES ('webphone','100',6000), ('webphone','101',6000), ('webphone','102',6000);
ALTER TABLE integration_recordings ADD COLUMN server_id VARCHAR(16) NOT NULL DEFAULT 'main';
GRANT SELECT ON zuri_integrations.integration_ext_map TO 'zuri_integ'@'192.168.200.55';
-- opt in the new ring event (6000 only)
UPDATE integration_endpoints SET event_types = CONCAT(event_types, ',agent.ringing')
 WHERE product_id = 6000 AND event_types NOT LIKE '%agent.ringing%';