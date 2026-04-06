"""
Fraud Detection Rules
Applied in Spark Structured Streaming via SQL expressions.
"""

HIGH_RISK_COUNTRIES = ["NG", "RU", "CN", "VE", "KP", "IR"]

FRAUD_RULES_SQL = """
    CASE
        -- Rule 1: High-value transaction (amount > $2000)
        WHEN amount > 2000.0 THEN 'HIGH_AMOUNT'

        -- Rule 2: Transaction from high-risk country
        WHEN country IN ('NG', 'RU', 'CN', 'VE', 'KP', 'IR') THEN 'HIGH_RISK_COUNTRY'

        -- Rule 3: Very high velocity (> 10 tx per minute computed upstream)
        WHEN tx_count_1min > 10 THEN 'HIGH_VELOCITY'

        -- Rule 4: Large amount + international
        WHEN amount > 500 AND is_international = true THEN 'LARGE_INTERNATIONAL'

        -- Rule 5: Abnormally high amount for streaming category
        WHEN merchant_category = 'streaming' AND amount > 100 THEN 'UNUSUAL_STREAMING_AMOUNT'

        ELSE NULL
    END
"""

RISK_SCORE_SQL = """
    (CASE WHEN amount > 2000 THEN 40 ELSE 0 END) +
    (CASE WHEN country IN ('NG', 'RU', 'CN', 'VE', 'KP', 'IR') THEN 30 ELSE 0 END) +
    (CASE WHEN tx_count_1min > 10 THEN 25 ELSE 0 END) +
    (CASE WHEN amount > 500 AND is_international = true THEN 20 ELSE 0 END) +
    (CASE WHEN merchant_category = 'streaming' AND amount > 100 THEN 10 ELSE 0 END)
"""
