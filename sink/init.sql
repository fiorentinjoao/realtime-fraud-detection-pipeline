CREATE TABLE IF NOT EXISTS transactions (
    transaction_id      VARCHAR(36)     PRIMARY KEY,
    user_id             VARCHAR(20)     NOT NULL,
    amount              DECIMAL(12, 2)  NOT NULL,
    currency            VARCHAR(3)      DEFAULT 'USD',
    merchant_id         VARCHAR(20),
    merchant_name       VARCHAR(100),
    merchant_category   VARCHAR(50),
    country             VARCHAR(5),
    is_international    BOOLEAN         DEFAULT FALSE,
    device_type         VARCHAR(20),
    ip_address          VARCHAR(45),
    card_last_four      VARCHAR(4),
    tx_count_1min       INTEGER         DEFAULT 1,
    fraud_rule          VARCHAR(50),
    risk_score          INTEGER         DEFAULT 0,
    event_timestamp     TIMESTAMP WITH TIME ZONE,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_transactions_user_id   ON transactions (user_id);
CREATE INDEX idx_transactions_timestamp ON transactions (event_timestamp);
CREATE INDEX idx_transactions_fraud_rule ON transactions (fraud_rule) WHERE fraud_rule IS NOT NULL;

CREATE TABLE IF NOT EXISTS fraud_alerts (
    id                  SERIAL          PRIMARY KEY,
    transaction_id      VARCHAR(36)     NOT NULL,
    user_id             VARCHAR(20)     NOT NULL,
    amount              DECIMAL(12, 2)  NOT NULL,
    country             VARCHAR(5),
    merchant_category   VARCHAR(50),
    fraud_rule          VARCHAR(50)     NOT NULL,
    risk_score          INTEGER         NOT NULL,
    tx_count_1min       INTEGER         DEFAULT 1,
    event_timestamp     TIMESTAMP WITH TIME ZONE,
    alerted_at          TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_fraud_alerts_user_id    ON fraud_alerts (user_id);
CREATE INDEX idx_fraud_alerts_rule       ON fraud_alerts (fraud_rule);
CREATE INDEX idx_fraud_alerts_timestamp  ON fraud_alerts (event_timestamp);

-- Useful views
CREATE VIEW v_fraud_summary AS
SELECT
    fraud_rule,
    COUNT(*)                        AS total_alerts,
    AVG(amount)                     AS avg_amount,
    AVG(risk_score)                 AS avg_risk_score,
    COUNT(DISTINCT user_id)         AS affected_users,
    MAX(event_timestamp)            AS last_alert
FROM fraud_alerts
GROUP BY fraud_rule
ORDER BY total_alerts DESC;

CREATE VIEW v_high_risk_users AS
SELECT
    user_id,
    COUNT(*)                        AS total_alerts,
    MAX(risk_score)                 AS max_risk_score,
    SUM(amount)                     AS total_flagged_amount,
    MAX(event_timestamp)            AS last_alert
FROM fraud_alerts
GROUP BY user_id
HAVING COUNT(*) >= 3
ORDER BY total_alerts DESC;
