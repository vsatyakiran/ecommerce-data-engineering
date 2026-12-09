
USE ecommerce_db;

-- ==========================================
-- STEP 1: CUSTOMERS (100 RECORDS)
-- ==========================================

INSERT INTO customers (
    first_name,
    last_name,
    email,
    phone,
    date_of_birth,
    gender,
    customer_status
)
WITH RECURSIVE seq AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 100
)
SELECT
    ELT(MOD(n - 1, 10) + 1,
        'Rahul', 'Priya', 'Arjun', 'Sneha', 'Kiran',
        'Ananya', 'Vikram', 'Neha', 'Rohan', 'Meera'),
    ELT(MOD(n - 1, 10) + 1,
        'Sharma', 'Reddy', 'Kumar', 'Patel', 'Verma',
        'Singh', 'Rao', 'Gupta', 'Das', 'Nair'),
    CONCAT('customer', n, '@example.com'),
    CONCAT('9', LPAD(100000000 + n, 9, '0')),
    DATE_SUB(CURDATE(), INTERVAL (20 + MOD(n, 35)) YEAR),
    ELT(MOD(n - 1, 3) + 1, 'MALE', 'FEMALE', 'OTHER'),
    CASE WHEN MOD(n, 20) = 0 THEN 'INACTIVE'
         ELSE 'ACTIVE' END
FROM seq;


-- ==========================================
-- STEP 2: ADDRESSES (150 RECORDS)
-- ==========================================

INSERT INTO addresses (
    customer_id,
    address_type,
    address_line,
    city,
    state,
    postal_code,
    country,
    is_default
)
WITH RECURSIVE seq AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 150
)
SELECT
    MOD(n - 1, 100) + 1,
    CASE WHEN MOD(n, 3) = 0 THEN 'BOTH'
         WHEN MOD(n, 2) = 0 THEN 'BILLING'
         ELSE 'SHIPPING' END,
    CONCAT('House No. ', n, ', Street ', MOD(n, 20) + 1),
    ELT(MOD(n - 1, 10) + 1,
        'Hyderabad', 'Bangalore', 'Chennai', 'Mumbai',
        'Pune', 'Delhi', 'Kolkata', 'Jaipur', 'Kochi', 'Vizag'),
    ELT(MOD(n - 1, 10) + 1,
        'Telangana', 'Karnataka', 'Tamil Nadu', 'Maharashtra',
        'Maharashtra', 'Delhi', 'West Bengal', 'Rajasthan',
        'Kerala', 'Andhra Pradesh'),
    LPAD(500000 + n, 6, '0'),
    'India',
    CASE WHEN n <= 100 THEN TRUE ELSE FALSE END
FROM seq;


-- ==========================================
-- STEP 3: CATEGORIES (15 RECORDS)
-- ==========================================

-- Root categories

INSERT INTO categories (category_name, description)
VALUES
('Electronics', 'Electronic devices and accessories'),
('Home & Kitchen', 'Home and kitchen products'),
('Fashion', 'Clothing and fashion products'),
('Books', 'Books and educational materials'),
('Sports', 'Sports and fitness products');

-- Child categories

INSERT INTO categories (
    category_name,
    parent_category_id,
    description
)
VALUES
('Mobiles', 1, 'Mobile phones'),
('Laptops', 1, 'Laptop computers'),
('Audio', 1, 'Audio equipment'),
('Accessories', 1, 'Electronic accessories'),
('Appliances', 2, 'Home appliances'),
('Furniture', 2, 'Home furniture'),
('Men Clothing', 3, 'Mens clothing'),
('Women Clothing', 3, 'Womens clothing'),
('Footwear', 3, 'Shoes and footwear'),
('Fiction', 4, 'Fiction books');


-- ==========================================
-- STEP 4: PRODUCTS (100 RECORDS)
-- ==========================================

INSERT INTO products (
    category_id,
    sku,
    product_name,
    description,
    current_price,
    product_status
)
WITH RECURSIVE seq AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 100
)
SELECT
    MOD(n - 1, 15) + 1,
    CONCAT('SKU-', LPAD(n, 5, '0')),
    CONCAT(
        (SELECT category_name
         FROM categories
         WHERE category_id = MOD(n - 1, 15) + 1),
        ' Product ',
        LPAD(n, 3, '0')
    ),
    CONCAT('Product description for item ', n),
    ROUND(500 + RAND() * 49500, 2),
    CASE WHEN MOD(n, 25) = 0 THEN 'INACTIVE'
         ELSE 'ACTIVE' END
FROM seq;


-- ==========================================
-- STEP 5: PRODUCT PRICE HISTORY
-- 100 INITIAL PRICE RECORDS
-- ==========================================

INSERT INTO product_price_history (
    product_id,
    price,
    effective_from,
    effective_to
)
SELECT
    product_id,
    current_price,
    created_at,
    NULL
FROM products;


-- ==========================================
-- STEP 6: INVENTORY (100 RECORDS)
-- ==========================================

INSERT INTO inventory (
    product_id,
    available_quantity,
    reserved_quantity
)
SELECT
    product_id,
    FLOOR(20 + RAND() * 480),
    FLOOR(RAND() * 10)
FROM products;


-- ==========================================
-- STEP 7: ORDERS (300 RECORDS)
-- ==========================================

INSERT INTO orders (
    customer_id,
    shipping_address_id,
    order_date,
    order_status,
    total_amount,
    currency,
    created_at,
    updated_at
)
WITH RECURSIVE seq AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 300
)
SELECT
    MOD(n - 1, 100) + 1,

    (
        SELECT address_id
        FROM addresses a
        WHERE a.customer_id = MOD(n - 1, 100) + 1
        ORDER BY address_id
        LIMIT 1
    ),

    DATE_SUB(
        NOW(6),
        INTERVAL FLOOR(RAND() * 180) DAY
    ),

    CASE
        WHEN MOD(n, 20) = 0 THEN 'CANCELLED'
        WHEN MOD(n, 10) = 0 THEN 'PROCESSING'
        WHEN MOD(n, 5) = 0 THEN 'SHIPPED'
        ELSE 'DELIVERED'
    END,

    0.00,
    'INR',

    DATE_SUB(
        NOW(6),
        INTERVAL FLOOR(RAND() * 180) DAY
    ),

    NOW(6)
FROM seq;


-- ==========================================
-- STEP 8: ORDER ITEMS (900 RECORDS)
-- 3 ITEMS PER ORDER
-- ==========================================

INSERT INTO order_items (
    order_id,
    product_id,
    quantity,
    unit_price
)
WITH RECURSIVE item_seq AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM item_seq WHERE n < 3
)
SELECT
    o.order_id,
    MOD((o.order_id * 7) + (s.n * 13), 100) + 1,
    MOD(o.order_id + s.n, 3) + 1,
    p.current_price
FROM orders o
CROSS JOIN item_seq s
JOIN products p
    ON p.product_id =
       MOD((o.order_id * 7) + (s.n * 13), 100) + 1;


-- ==========================================
-- STEP 9: UPDATE ORDER TOTALS
-- ==========================================

UPDATE orders o
JOIN (
    SELECT
        order_id,
        SUM(subtotal) AS calculated_total
    FROM order_items
    GROUP BY order_id
) x
    ON o.order_id = x.order_id
SET o.total_amount = x.calculated_total;


-- ==========================================
-- STEP 10: PAYMENTS (300 RECORDS)
-- ==========================================

INSERT INTO payments (
    order_id,
    amount,
    payment_method,
    payment_status,
    created_at,
    updated_at
)
SELECT
    order_id,
    total_amount,

    ELT(
        MOD(order_id - 1, 5) + 1,
        'UPI',
        'CREDIT_CARD',
        'DEBIT_CARD',
        'NET_BANKING',
        'WALLET'
    ),

    CASE
        WHEN MOD(order_id, 20) = 18 THEN 'FAILED'
        WHEN MOD(order_id, 20) = 19 THEN 'PENDING'
        ELSE 'SUCCESS'
    END,

    order_date,
    order_date

FROM orders;


-- ==========================================
-- STEP 11: INITIAL PAYMENT TRANSACTIONS
-- 300 RECORDS
-- ==========================================

INSERT INTO payment_transactions (
    payment_id,
    transaction_reference,
    transaction_type,
    amount,
    transaction_status,
    transaction_date,
    gateway_response
)
SELECT
    payment_id,
    CONCAT('TXN-INITIAL-', payment_id),
    'PAYMENT',
    amount,

    CASE
        WHEN payment_status = 'FAILED' THEN 'FAILED'
        WHEN payment_status = 'PENDING' THEN 'PENDING'
        ELSE 'SUCCESS'
    END,

    DATE_ADD(created_at, INTERVAL 5 MINUTE),

    CASE
        WHEN payment_status = 'FAILED' THEN 'Payment declined'
        WHEN payment_status = 'PENDING' THEN 'Awaiting confirmation'
        ELSE 'Payment successful'
    END

FROM payments;


-- ==========================================
-- STEP 12: PAYMENT RETRIES
-- 8 ADDITIONAL SUCCESSFUL ATTEMPTS
-- ==========================================

INSERT INTO payment_transactions (
    payment_id,
    transaction_reference,
    transaction_type,
    amount,
    transaction_status,
    transaction_date,
    gateway_response
)
SELECT
    payment_id,
    CONCAT('TXN-RETRY-', payment_id),
    'PAYMENT',
    amount,
    'SUCCESS',
    DATE_ADD(created_at, INTERVAL 10 MINUTE),
    'Payment successful after retry'
FROM payments
WHERE MOD(order_id, 40) = 18;


-- Update payments where the retry succeeded

SET SQL_SAFE_UPDATES = 0;

UPDATE payments
SET
    payment_status = 'SUCCESS',
    updated_at = NOW(6)
WHERE MOD(order_id, 40) = 18;

SET SQL_SAFE_UPDATES = 1;
	

-- ==========================================
-- COMPLETED
-- ==========================================

SELECT 'E-commerce sample data generation completed!'
AS execution_status;
