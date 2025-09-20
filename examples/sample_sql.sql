-- Sample SQL file for testing data lineage extraction
-- This file demonstrates various SQL operations that should be detected

-- Create a staging table
CREATE TABLE staging.users (
    user_id INTEGER,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    email VARCHAR(100),
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);

-- Insert data into staging table
INSERT INTO staging.users (user_id, first_name, last_name, email, created_at, updated_at)
SELECT 
    id,
    first_name,
    last_name,
    email,
    CURRENT_TIMESTAMP,
    CURRENT_TIMESTAMP
FROM raw.user_data;

-- Create a dimension table
CREATE TABLE dim.users (
    user_id INTEGER PRIMARY KEY,
    full_name VARCHAR(101),
    email VARCHAR(100),
    is_active BOOLEAN,
    created_date DATE,
    updated_date DATE
);

-- Transform data from staging to dimension
INSERT INTO dim.users (user_id, full_name, email, is_active, created_date, updated_date)
SELECT 
    user_id,
    CONCAT(first_name, ' ', last_name) as full_name,
    email,
    TRUE as is_active,
    DATE(created_at) as created_date,
    DATE(updated_at) as updated_date
FROM staging.users
WHERE email IS NOT NULL;

-- Create a fact table
CREATE TABLE fact.orders (
    order_id INTEGER,
    user_id INTEGER,
    product_id INTEGER,
    quantity INTEGER,
    unit_price DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    order_date DATE,
    created_at TIMESTAMP
);

-- Insert data into fact table
INSERT INTO fact.orders (order_id, user_id, product_id, quantity, unit_price, total_amount, order_date, created_at)
SELECT 
    o.id as order_id,
    o.user_id,
    o.product_id,
    o.quantity,
    p.price as unit_price,
    o.quantity * p.price as total_amount,
    o.order_date,
    CURRENT_TIMESTAMP
FROM raw.orders o
JOIN raw.products p ON o.product_id = p.id
WHERE o.status = 'completed';

-- Create a view for reporting
CREATE VIEW reporting.user_orders AS
SELECT 
    u.user_id,
    u.full_name,
    u.email,
    COUNT(o.order_id) as total_orders,
    SUM(o.total_amount) as total_spent,
    MAX(o.order_date) as last_order_date
FROM dim.users u
LEFT JOIN fact.orders o ON u.user_id = o.user_id
GROUP BY u.user_id, u.full_name, u.email;

-- Update existing records
UPDATE dim.users 
SET is_active = FALSE, updated_date = CURRENT_DATE
WHERE user_id IN (
    SELECT user_id 
    FROM fact.orders 
    WHERE order_date < DATEADD(day, -365, CURRENT_DATE)
);

-- Delete old staging data
DELETE FROM staging.users 
WHERE created_at < DATEADD(day, -30, CURRENT_TIMESTAMP);
