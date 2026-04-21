CREATE DATABASE IF NOT EXISTS caffeine_db;
USE caffeine_db;

CREATE TABLE IF NOT EXISTS events (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    user_id         VARCHAR(20),
    age_group       VARCHAR(10),
    city            VARCHAR(50),
    beverage_type   VARCHAR(50),
    brand           VARCHAR(50),
    caffeine_mg     INT,
    cumulative_mg   INT,
    event_time      DATETIME,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS daily_summary (
    summary_date    DATE,
    city            VARCHAR(50),
    total_events    INT,
    total_caffeine  INT,
    avg_per_user    FLOAT,
    PRIMARY KEY (summary_date, city)
);

CREATE TABLE IF NOT EXISTS alerts (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    user_id         VARCHAR(20),
    cumulative_mg   INT,
    alert_message   VARCHAR(255),
    alert_time      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);