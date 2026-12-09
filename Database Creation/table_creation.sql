
USE ecommerce_db;

-- ==========================================
-- 1. CUSTOMERS
-- ==========================================

CREATE TABLE customers (
    customer_id INT AUTO_INCREMENT PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(255) NOT NULL UNIQUE,
    phone VARCHAR(20),
    date_of_birth DATE,
    gender VARCHAR(20),
    customer_status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT chk_customer_status
        CHECK (customer_status IN ('ACTIVE', 'INACTIVE', 'BLOCKED'))
) ENGINE=InnoDB;


-- ==========================================
-- 2. ADDRESSES
-- ==========================================

CREATE TABLE addresses (
    address_id INT AUTO_INCREMENT PRIMARY KEY,
    customer_id INT NOT NULL,
    address_type VARCHAR(20) NOT NULL DEFAULT 'SHIPPING',
    address_line VARCHAR(255) NOT NULL,
    city VARCHAR(100) NOT NULL,
    state VARCHAR(100) NOT NULL,
    postal_code VARCHAR(20) NOT NULL,
    country VARCHAR(100) NOT NULL,
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_address_customer
        FOREIGN KEY (customer_id)
        REFERENCES customers(customer_id),

    CONSTRAINT uq_customer_address
        UNIQUE (customer_id, address_id),

    CONSTRAINT chk_address_type
        CHECK (address_type IN ('BILLING', 'SHIPPING', 'BOTH')),

    INDEX idx_addresses_customer (customer_id)
) ENGINE=InnoDB;


-- ==========================================
-- 3. CATEGORIES
-- Supports parent and child categories
-- ==========================================

CREATE TABLE categories (
    category_id INT AUTO_INCREMENT PRIMARY KEY,
    category_name VARCHAR(150) NOT NULL,
    parent_category_id INT,
    description VARCHAR(500),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_category_parent
        FOREIGN KEY (parent_category_id)
        REFERENCES categories(category_id)
        ON DELETE SET NULL,

    INDEX idx_category_parent (parent_category_id)
) ENGINE=InnoDB;


-- ==========================================
-- 4. PRODUCTS
-- ==========================================

CREATE TABLE products (
    product_id INT AUTO_INCREMENT PRIMARY KEY,
    category_id INT NOT NULL,
    sku VARCHAR(100) NOT NULL UNIQUE,
    product_name VARCHAR(255) NOT NULL,
    description TEXT,
    current_price DECIMAL(12,2) NOT NULL,
    product_status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_product_category
        FOREIGN KEY (category_id)
        REFERENCES categories(category_id),

    CONSTRAINT chk_product_price
        CHECK (current_price >= 0),

    CONSTRAINT chk_product_status
        CHECK (product_status IN ('ACTIVE', 'INACTIVE', 'DISCONTINUED')),

    INDEX idx_products_category (category_id)
) ENGINE=InnoDB;


-- ==========================================
-- 5. PRODUCT PRICE HISTORY
-- Preserves historical price changes
-- ==========================================

CREATE TABLE product_price_history (
    price_history_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_id INT NOT NULL,
    price DECIMAL(12,2) NOT NULL,
    effective_from DATETIME(6) NOT NULL,
    effective_to DATETIME(6),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_price_product
        FOREIGN KEY (product_id)
        REFERENCES products(product_id),

    CONSTRAINT chk_historical_price
        CHECK (price >= 0),

    CONSTRAINT chk_price_period
        CHECK (
            effective_to IS NULL
            OR effective_to > effective_from
        ),

    INDEX idx_price_product (product_id),
    INDEX idx_price_effective (product_id, effective_from)
) ENGINE=InnoDB;


-- ==========================================
-- 6. INVENTORY
-- One inventory record per product
-- ==========================================

CREATE TABLE inventory (
    inventory_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_id INT NOT NULL UNIQUE,
    available_quantity INT NOT NULL DEFAULT 0,
    reserved_quantity INT NOT NULL DEFAULT 0,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_inventory_product
        FOREIGN KEY (product_id)
        REFERENCES products(product_id),

    CONSTRAINT chk_available_quantity
        CHECK (available_quantity >= 0),

    CONSTRAINT chk_reserved_quantity
        CHECK (reserved_quantity >= 0)
) ENGINE=InnoDB;


-- ==========================================
-- 7. ORDERS
-- ==========================================

CREATE TABLE orders (
    order_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    customer_id INT NOT NULL,
    shipping_address_id INT NOT NULL,
    order_date DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    order_status VARCHAR(30) NOT NULL DEFAULT 'PLACED',
    total_amount DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    currency CHAR(3) NOT NULL DEFAULT 'INR',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_order_customer
        FOREIGN KEY (customer_id)
        REFERENCES customers(customer_id),

    CONSTRAINT fk_order_shipping_address
        FOREIGN KEY (customer_id, shipping_address_id)
        REFERENCES addresses(customer_id, address_id),

    CONSTRAINT chk_order_amount
        CHECK (total_amount >= 0),

    CONSTRAINT chk_order_status
        CHECK (
            order_status IN (
                'PLACED',
                'CONFIRMED',
                'PROCESSING',
                'SHIPPED',
                'DELIVERED',
                'CANCELLED',
                'RETURNED'
            )
        ),

    INDEX idx_orders_customer (customer_id),
    INDEX idx_orders_date (order_date),
    INDEX idx_orders_status (order_status)
) ENGINE=InnoDB;


-- ==========================================
-- 8. ORDER ITEMS
-- Multiple products can belong to one order
-- ==========================================

CREATE TABLE order_items (
    order_item_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(12,2) NOT NULL,
    subtotal DECIMAL(14,2)
        GENERATED ALWAYS AS (quantity * unit_price) STORED,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_orderitem_order
        FOREIGN KEY (order_id)
        REFERENCES orders(order_id),

    CONSTRAINT fk_orderitem_product
        FOREIGN KEY (product_id)
        REFERENCES products(product_id),

    CONSTRAINT chk_orderitem_quantity
        CHECK (quantity > 0),

    CONSTRAINT chk_orderitem_price
        CHECK (unit_price >= 0),

    INDEX idx_orderitems_order (order_id),
    INDEX idx_orderitems_product (product_id)
) ENGINE=InnoDB;


-- ==========================================
-- 9. PAYMENTS
-- An order can have multiple payment records
-- ==========================================

CREATE TABLE payments (
    payment_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    amount DECIMAL(12,2) NOT NULL,
    payment_method VARCHAR(30) NOT NULL,
    payment_status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    CONSTRAINT fk_payment_order
        FOREIGN KEY (order_id)
        REFERENCES orders(order_id),

    CONSTRAINT chk_payment_amount
        CHECK (amount >= 0),

    CONSTRAINT chk_payment_method
        CHECK (
            payment_method IN (
                'UPI',
                'CREDIT_CARD',
                'DEBIT_CARD',
                'NET_BANKING',
                'COD',
                'WALLET'
            )
        ),

    CONSTRAINT chk_payment_status
        CHECK (
            payment_status IN (
                'PENDING',
                'PROCESSING',
                'SUCCESS',
                'FAILED',
                'REFUNDED',
                'PARTIALLY_REFUNDED'
            )
        ),

    INDEX idx_payments_order (order_id),
    INDEX idx_payments_status (payment_status)
) ENGINE=InnoDB;


-- ==========================================
-- 10. PAYMENT TRANSACTIONS
-- Records individual payment attempts/events
-- ==========================================

CREATE TABLE payment_transactions (
    transaction_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    payment_id BIGINT NOT NULL,
    transaction_reference VARCHAR(150) NOT NULL UNIQUE,
    transaction_type VARCHAR(30) NOT NULL,
    amount DECIMAL(12,2) NOT NULL,
    transaction_status VARCHAR(30) NOT NULL,
    transaction_date DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    gateway_response VARCHAR(500),

    CONSTRAINT fk_transaction_payment
        FOREIGN KEY (payment_id)
        REFERENCES payments(payment_id),

    CONSTRAINT chk_transaction_amount
        CHECK (amount >= 0),

    CONSTRAINT chk_transaction_type
        CHECK (
            transaction_type IN (
                'AUTHORIZE',
                'CAPTURE',
                'PAYMENT',
                'REFUND'
            )
        ),

    CONSTRAINT chk_transaction_status
        CHECK (
            transaction_status IN (
                'INITIATED',
                'SUCCESS',
                'FAILED',
                'PENDING'
            )
        ),

    INDEX idx_transactions_payment (payment_id),
    INDEX idx_transactions_date (transaction_date)
) ENGINE=InnoDB;


-- ==========================================
-- VERIFY TABLE CREATION
-- ==========================================

SHOW TABLES;

USE ecommerce_db;

SHOW TABLES;

DESCRIBE customers;
DESCRIBE orders;
DESCRIBE order_items;
DESCRIBE payments;
DESCRIBE payment_transactions;