-- =============================================================================
-- Part 1: Data Exploration & Understanding
-- Target views: vw_raw_customers, vw_raw_orders
-- Database: shopdata.db
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. CUSTOMER OVERVIEW
-- ---------------------------------------------------------------------------

-- Row count and basic profile
SELECT COUNT(*) AS total_customer_rows FROM vw_raw_customers;

SELECT customer_id, full_name, email, phone, signup_date
FROM vw_raw_customers
ORDER BY customer_id, signup_date;

-- ---------------------------------------------------------------------------
-- 2. CUSTOMER DATA QUALITY: DUPLICATE IDs
-- A valid customer_id should be unique; duplicates indicate source-system issues.
-- ---------------------------------------------------------------------------

SELECT customer_id, COUNT(*) AS record_count
FROM vw_raw_customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- Inspect conflicting attributes for duplicated customer_id = 1
SELECT customer_id, full_name, email, phone, signup_date
FROM vw_raw_customers
WHERE customer_id = 1;

-- Inspect conflicting attributes for duplicated customer_id = 2
SELECT customer_id, full_name, email, phone, signup_date
FROM vw_raw_customers
WHERE customer_id = 2;

-- ---------------------------------------------------------------------------
-- 3. CUSTOMER DATA QUALITY: MISSING VALUES
-- ---------------------------------------------------------------------------

-- Customers with missing email
SELECT customer_id, full_name, email, phone
FROM vw_raw_customers
WHERE email IS NULL OR TRIM(email) = '';

-- Customers with missing phone
SELECT customer_id, full_name, email, phone
FROM vw_raw_customers
WHERE phone IS NULL OR TRIM(phone) = '';

-- Customers missing both email and phone (unreachable)
SELECT customer_id, full_name, email, phone, signup_date
FROM vw_raw_customers
WHERE (email IS NULL OR TRIM(email) = '')
  AND (phone IS NULL OR TRIM(phone) = '');

-- ---------------------------------------------------------------------------
-- 4. CUSTOMER DATA QUALITY: PHONE FORMAT INCONSISTENCY
-- Phone numbers appear in many formats; some values are not valid phone numbers.
-- ---------------------------------------------------------------------------

SELECT customer_id, full_name, phone,
       LENGTH(phone) AS phone_length,
       CASE
           WHEN phone GLOB '*[A-Za-z]*' THEN 'contains_letters'
           WHEN phone LIKE 'Ext%'         THEN 'extension_not_phone'
           WHEN phone LIKE '+%'           THEN 'international_plus'
           WHEN phone LIKE '(%'           THEN 'parentheses_format'
           ELSE 'other'
       END AS phone_pattern
FROM vw_raw_customers
WHERE phone IS NOT NULL
ORDER BY customer_id;

-- ---------------------------------------------------------------------------
-- 5. ORDER OVERVIEW
-- ---------------------------------------------------------------------------

SELECT COUNT(*) AS total_orders FROM vw_raw_orders;

SELECT order_id, customer_id, order_date, total_amount, currency, status
FROM vw_raw_orders
ORDER BY order_id;

-- ---------------------------------------------------------------------------
-- 6. ORDER DATA QUALITY: INVALID AMOUNTS
-- Negative or zero totals should not appear on completed orders.
-- ---------------------------------------------------------------------------

SELECT order_id, customer_id, total_amount, currency, status
FROM vw_raw_orders
WHERE total_amount < 0;

SELECT order_id, customer_id, total_amount, currency, status
FROM vw_raw_orders
WHERE total_amount = 0;

-- ---------------------------------------------------------------------------
-- 7. ORDER DATA QUALITY: ORPHAN ORDERS (REFERENTIAL INTEGRITY)
-- Orders referencing customer_id that does not exist in the customer view.
-- ---------------------------------------------------------------------------

SELECT o.order_id, o.customer_id, o.order_date, o.total_amount, o.status
FROM vw_raw_orders o
LEFT JOIN (SELECT DISTINCT customer_id FROM vw_raw_customers) c
  ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- ---------------------------------------------------------------------------
-- 8. ORDER DATA QUALITY: MISSING REQUIRED FIELDS
-- ---------------------------------------------------------------------------

-- Orders with missing order_date
SELECT order_id, customer_id, order_date, total_amount, status
FROM vw_raw_orders
WHERE order_date IS NULL;

-- Orders with missing currency
SELECT order_id, customer_id, order_date, total_amount, currency, status
FROM vw_raw_orders
WHERE currency IS NULL OR TRIM(currency) = '';

-- ---------------------------------------------------------------------------
-- 9. ORDER DATA QUALITY: STATUS DISTRIBUTION
-- ---------------------------------------------------------------------------

SELECT status, COUNT(*) AS order_count,
       ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM vw_raw_orders), 1) AS pct
FROM vw_raw_orders
GROUP BY status
ORDER BY order_count DESC;

-- ---------------------------------------------------------------------------
-- 10. CROSS-VIEW ANALYSIS: CUSTOMER ORDER SUMMARY
-- Helps spot customers with unusual order patterns after deduplication.
-- ---------------------------------------------------------------------------

SELECT
    c.customer_id,
    c.full_name,
    COUNT(DISTINCT o.order_id) AS order_count,
    SUM(o.total_amount)        AS raw_total_amount
FROM vw_raw_customers c
LEFT JOIN vw_raw_orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.full_name
ORDER BY order_count DESC, c.customer_id;
