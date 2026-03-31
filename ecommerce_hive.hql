-- ============================================================
-- E-Commerce Sales Analysis — Hive Queries
-- Dataset: Olist Brazilian E-Commerce (Kaggle)
-- Run with: hive -f ecommerce_hive.hql
-- ============================================================


-- ============================================================
-- SECTION 1: DATABASE & EXTERNAL TABLE SETUP
-- ============================================================

CREATE DATABASE IF NOT EXISTS ecommerce;
USE ecommerce;

-- Orders table
CREATE EXTERNAL TABLE IF NOT EXISTS orders (
    order_id                       STRING,
    customer_id                    STRING,
    order_status                   STRING,
    order_purchase_timestamp       STRING,
    order_approved_at              STRING,
    order_delivered_carrier_date   STRING,
    order_delivered_customer_date  STRING,
    order_estimated_delivery_date  STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/ecommerce/orders/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Order items table
CREATE EXTERNAL TABLE IF NOT EXISTS order_items (
    order_id             STRING,
    order_item_id        INT,
    product_id           STRING,
    seller_id            STRING,
    shipping_limit_date  STRING,
    price                DOUBLE,
    freight_value        DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/ecommerce/order_items/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Products table
CREATE EXTERNAL TABLE IF NOT EXISTS products (
    product_id                 STRING,
    product_category_name      STRING,
    product_name_length        INT,
    product_description_length INT,
    product_photos_qty         INT,
    product_weight_g           DOUBLE,
    product_length_cm          DOUBLE,
    product_height_cm          DOUBLE,
    product_width_cm           DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/ecommerce/products/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Customers table
CREATE EXTERNAL TABLE IF NOT EXISTS customers (
    customer_id               STRING,
    customer_unique_id        STRING,
    customer_zip_code_prefix  STRING,
    customer_city             STRING,
    customer_state            STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/ecommerce/customers/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Order payments table
CREATE EXTERNAL TABLE IF NOT EXISTS order_payments (
    order_id              STRING,
    payment_sequential    INT,
    payment_type          STRING,
    payment_installments  INT,
    payment_value         DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/ecommerce/payments/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Order reviews table
CREATE EXTERNAL TABLE IF NOT EXISTS order_reviews (
    review_id               STRING,
    order_id                STRING,
    review_score            INT,
    review_comment_title    STRING,
    review_comment_message  STRING,
    review_creation_date    STRING,
    review_answer_timestamp STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/ecommerce/reviews/'
TBLPROPERTIES ('skip.header.line.count'='1');


-- ============================================================
-- SECTION 2: OVERVIEW QUERIES
-- ============================================================

-- Q1. Total orders, revenue, and avg order value
SELECT
    COUNT(DISTINCT o.order_id)                      AS total_orders,
    ROUND(SUM(oi.price + oi.freight_value), 2)      AS total_revenue,
    ROUND(AVG(oi.price + oi.freight_value), 2)      AS avg_order_value,
    COUNT(DISTINCT o.customer_id)                   AS unique_customers
FROM orders o
JOIN order_items oi ON o.order_id = oi.order_id
WHERE o.order_status = 'delivered';


-- Q2. Order status breakdown
SELECT
    order_status,
    COUNT(*)                                        AS order_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_share
FROM orders
GROUP BY order_status
ORDER BY order_count DESC;


-- ============================================================
-- SECTION 3: TIME-SERIES ANALYSIS
-- ============================================================

-- Q3. Monthly revenue trend
SELECT
    SUBSTR(o.order_purchase_timestamp, 1, 7)        AS year_month,
    COUNT(DISTINCT o.order_id)                      AS orders_placed,
    ROUND(SUM(oi.price), 2)                         AS product_revenue,
    ROUND(SUM(oi.freight_value), 2)                 AS freight_revenue,
    ROUND(SUM(oi.price + oi.freight_value), 2)      AS total_revenue
FROM orders o
JOIN order_items oi ON o.order_id = oi.order_id
WHERE o.order_status = 'delivered'
  AND o.order_purchase_timestamp IS NOT NULL
GROUP BY SUBSTR(o.order_purchase_timestamp, 1, 7)
ORDER BY year_month;


-- Q4. Day-of-week order volume (0=Sunday, 6=Saturday)
SELECT
    CASE pmod(datediff(TO_DATE(order_purchase_timestamp), '2012-01-01'), 7)
        WHEN 0 THEN 'Sunday'
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        ELSE 'Saturday'
    END                                             AS day_of_week,
    COUNT(*)                                        AS order_count
FROM orders
WHERE order_status = 'delivered'
GROUP BY pmod(datediff(TO_DATE(order_purchase_timestamp), '2012-01-01'), 7)
ORDER BY order_count DESC;


-- ============================================================
-- SECTION 4: PRODUCT & CATEGORY ANALYSIS
-- ============================================================

-- Q5. Top 15 product categories by revenue
SELECT
    COALESCE(p.product_category_name, 'Unknown')   AS category,
    COUNT(DISTINCT oi.order_id)                     AS total_orders,
    ROUND(SUM(oi.price), 2)                         AS total_revenue,
    ROUND(AVG(oi.price), 2)                         AS avg_item_price
FROM order_items oi
JOIN products p ON oi.product_id = p.product_id
JOIN orders o ON oi.order_id = o.order_id
WHERE o.order_status = 'delivered'
GROUP BY p.product_category_name
ORDER BY total_revenue DESC
LIMIT 15;


-- Q6. Average review score by product category
SELECT
    COALESCE(p.product_category_name, 'Unknown')   AS category,
    COUNT(r.review_id)                              AS review_count,
    ROUND(AVG(r.review_score), 2)                  AS avg_review_score
FROM order_reviews r
JOIN orders o ON r.order_id = o.order_id
JOIN order_items oi ON o.order_id = oi.order_id
JOIN products p ON oi.product_id = p.product_id
GROUP BY p.product_category_name
HAVING COUNT(r.review_id) > 100
ORDER BY avg_review_score DESC
LIMIT 15;


-- ============================================================
-- SECTION 5: CUSTOMER & GEO ANALYSIS
-- ============================================================

-- Q7. Top 10 states by order volume and revenue
SELECT
    c.customer_state                                AS state,
    COUNT(DISTINCT o.order_id)                      AS total_orders,
    ROUND(SUM(oi.price), 2)                         AS total_revenue,
    COUNT(DISTINCT c.customer_unique_id)            AS unique_customers
FROM orders o
JOIN order_items oi ON o.order_id = oi.order_id
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered'
GROUP BY c.customer_state
ORDER BY total_orders DESC
LIMIT 10;


-- Q8. Top 10 cities by order count
SELECT
    c.customer_city                                 AS city,
    c.customer_state                                AS state,
    COUNT(DISTINCT o.order_id)                      AS total_orders
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered'
GROUP BY c.customer_city, c.customer_state
ORDER BY total_orders DESC
LIMIT 10;


-- ============================================================
-- SECTION 6: PAYMENT ANALYSIS
-- ============================================================

-- Q9. Payment type distribution
SELECT
    payment_type,
    COUNT(*)                                        AS transaction_count,
    ROUND(SUM(payment_value), 2)                    AS total_value,
    ROUND(AVG(payment_installments), 2)             AS avg_installments
FROM order_payments
GROUP BY payment_type
ORDER BY transaction_count DESC;


-- Q10. High-value orders (top 1% by payment value)
SELECT
    op.order_id,
    ROUND(SUM(op.payment_value), 2)                 AS total_paid,
    o.order_status,
    c.customer_state
FROM order_payments op
JOIN orders o ON op.order_id = o.order_id
JOIN customers c ON o.customer_id = c.customer_id
GROUP BY op.order_id, o.order_status, c.customer_state
HAVING SUM(op.payment_value) > 1000
ORDER BY total_paid DESC
LIMIT 20;


-- ============================================================
-- SECTION 7: DELIVERY PERFORMANCE
-- ============================================================

-- Q11. Average delivery time by state (days)
SELECT
    c.customer_state                                AS state,
    COUNT(*)                                        AS delivered_orders,
    ROUND(AVG(
        datediff(
            TO_DATE(o.order_delivered_customer_date),
            TO_DATE(o.order_purchase_timestamp)
        )
    ), 1)                                           AS avg_delivery_days,
    ROUND(AVG(
        datediff(
            TO_DATE(o.order_estimated_delivery_date),
            TO_DATE(o.order_delivered_customer_date)
        )
    ), 1)                                           AS avg_days_before_estimate
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.order_status = 'delivered'
  AND o.order_delivered_customer_date IS NOT NULL
  AND o.order_purchase_timestamp IS NOT NULL
GROUP BY c.customer_state
ORDER BY avg_delivery_days ASC;


-- Q12. Late deliveries (delivered after estimated date)
SELECT
    COUNT(*)                                        AS late_deliveries,
    ROUND(100.0 * COUNT(*) / (
        SELECT COUNT(*) FROM orders WHERE order_status = 'delivered'
    ), 2)                                           AS pct_late
FROM orders
WHERE order_status = 'delivered'
  AND order_delivered_customer_date > order_estimated_delivery_date;
