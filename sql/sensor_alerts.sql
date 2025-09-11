CREATE TABLE sensor_alerts (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  sensor_type VARCHAR(32)  NOT NULL,   -- temperature / particle_0_3 ...
  sensor_id   VARCHAR(128) NOT NULL,
  alert_ts    BIGINT       NOT NULL,   -- latest_ts를 그대로 저장 (epoch seconds)
  val         DOUBLE       NULL,
  unit        VARCHAR(32)  NULL,
  zone_id     VARCHAR(64)  NULL,
  created_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uniq_event (sensor_type, sensor_id, alert_ts),
  KEY idx_time (alert_ts),
  KEY idx_sensor_time (sensor_id, alert_ts)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
