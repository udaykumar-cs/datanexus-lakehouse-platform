-- ==========================================
-- DataNexus AI - Data Warehouse Initialization
-- Star Schema (PostgreSQL / AWS RDS Equivalent)
-- ==========================================

CREATE TABLE IF NOT EXISTS dim_users (
    user_id VARCHAR(50) PRIMARY KEY,
    username VARCHAR(100) NOT NULL,
    email VARCHAR(150),
    country VARCHAR(50),
    account_created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    risk_level VARCHAR(20) DEFAULT 'LOW'
);

CREATE TABLE IF NOT EXISTS dim_products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(150) NOT NULL,
    category VARCHAR(50) NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,
    stock_quantity INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id VARCHAR(64) PRIMARY KEY,
    user_id VARCHAR(50) REFERENCES dim_users(user_id),
    product_id VARCHAR(50) REFERENCES dim_products(product_id),
    quantity INT NOT NULL,
    total_amount DECIMAL(12, 2) NOT NULL,
    payment_method VARCHAR(30) NOT NULL,
    status VARCHAR(30) NOT NULL,
    ip_address VARCHAR(45),
    transaction_time TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS anomaly_alerts (
    alert_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(64) NOT NULL,
    anomaly_score FLOAT NOT NULL,
    anomaly_reason VARCHAR(255) NOT NULL,
    severity VARCHAR(20) DEFAULT 'HIGH',
    detected_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(30) DEFAULT 'PENDING_REVIEW'
);

-- Indexes for lightning fast queries and low resource consumption
CREATE INDEX IF NOT EXISTS idx_transactions_time ON fact_transactions(transaction_time);
CREATE INDEX IF NOT EXISTS idx_transactions_user ON fact_transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_alerts_tx ON anomaly_alerts(transaction_id);

-- Seed initial master reference records for mock testing
INSERT INTO dim_users (user_id, username, email, country, risk_level)
VALUES 
    ('USR_1001', 'rahul_sharma', 'rahul@example.com', 'IN', 'LOW'),
    ('USR_1002', 'priya_patel', 'priya@example.com', 'IN', 'LOW'),
    ('USR_1003', 'john_doe', 'john@example.com', 'US', 'MEDIUM'),
    ('USR_1004', 'alex_smith', 'alex@example.com', 'UK', 'LOW')
ON CONFLICT (user_id) DO NOTHING;

INSERT INTO dim_products (product_id, product_name, category, unit_price, stock_quantity)
VALUES 
    ('PROD_001', 'Cloud Native Analytics Book', 'Education', 49.99, 100),
    ('PROD_002', 'Enterprise Data Pipeline Hub', 'Software', 499.00, 50),
    ('PROD_003', 'Wireless Sensor Node', 'Hardware', 89.50, 200),
    ('PROD_004', 'Machine Learning Accelerator Kit', 'Hardware', 299.99, 30)
ON CONFLICT (product_id) DO NOTHING;
