-- مسح الجداول لو موجودة مسبقاً
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_customers;
DROP TABLE IF EXISTS dim_employees;
DROP TABLE IF EXISTS dim_products;
DROP TABLE IF EXISTS dim_shippers;
DROP TABLE IF EXISTS dim_date;

-- 1. جدول العملاء
CREATE TABLE dim_customers (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(10) NOT NULL UNIQUE, -- مهم للـ UPSERT
    company_name VARCHAR(40) NOT NULL,
    contact_name VARCHAR(30) NULL,
    contact_title VARCHAR(30) NULL,
    city VARCHAR(15) NULL,
    region VARCHAR(15) NULL,
    postal_code VARCHAR(10) NULL,
    country VARCHAR(15) NULL,
    customer_demographic TEXT NULL
);

-- 2. جدول الموظفين
CREATE TABLE dim_employees (
    employee_key SERIAL PRIMARY KEY,
    employee_id INT NOT NULL UNIQUE, -- مهم للـ UPSERT
    first_name VARCHAR(10) NOT NULL,
    last_name VARCHAR(20) NOT NULL,
    title VARCHAR(30) NULL,
    birth_date TIMESTAMP NULL,
    hire_date TIMESTAMP NULL,
    city VARCHAR(15) NULL,
    region VARCHAR(15) NULL,
    country VARCHAR(15) NULL,
    reports_to_name VARCHAR(40) NULL,
    employee_territories TEXT NULL
);

-- 3. جدول المنتجات
CREATE TABLE dim_products (
    product_key SERIAL PRIMARY KEY,
    product_id INT NOT NULL UNIQUE, -- مهم للـ UPSERT
    product_name VARCHAR(40) NOT NULL,
    category_name VARCHAR(15) NULL,
    category_description TEXT NULL,
    quantity_per_unit VARCHAR(20) NULL,
    units_in_stock SMALLINT NULL,
    units_on_order SMALLINT NULL,
    reorder_level SMALLINT NULL,
    discontinued_status INT NOT NULL,
    supplier_name VARCHAR(40) NULL,
    supplier_country VARCHAR(15) NULL
);

-- 4. جدول شركات الشحن
CREATE TABLE dim_shippers (
    shipper_key SERIAL PRIMARY KEY,
    shipper_id INT NOT NULL UNIQUE, -- مهم للـ UPSERT
    company_name VARCHAR(40) NOT NULL,
    phone VARCHAR(24) NULL
);

-- 5. جدول التاريخ (تم مده حتى 2030 عشان الأوردرات الجديدة متضربش Error)
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY, 
    full_date TIMESTAMP NOT NULL,
    day_of_week SMALLINT NOT NULL,
    day_name VARCHAR(10) NOT NULL,
    day_of_month SMALLINT NOT NULL,
    month_number SMALLINT NOT NULL,
    month_name VARCHAR(10) NOT NULL,
    quarter SMALLINT NOT NULL,
    year SMALLINT NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

-- 6. جدول الحقائق (المبيعات)
CREATE TABLE fact_sales (
    order_detail_key SERIAL PRIMARY KEY,
    order_id INT NOT NULL,
    customer_key INT NOT NULL REFERENCES dim_customers(customer_key),
    employee_key INT NOT NULL REFERENCES dim_employees(employee_key),
    product_key INT NOT NULL REFERENCES dim_products(product_key),
    shipper_key INT NULL REFERENCES dim_shippers(shipper_key),
    order_date_key INT NOT NULL REFERENCES dim_date(date_key),
    required_date_key INT NULL REFERENCES dim_date(date_key),
    shipped_date_key INT NULL REFERENCES dim_date(date_key),
    
    -- Measures
    unit_price REAL NOT NULL,
    quantity SMALLINT NOT NULL,
    discount REAL NOT NULL,
    gross_amount NUMERIC(18,2) NOT NULL,
    discount_amount NUMERIC(18,2) NOT NULL,
    net_amount NUMERIC(18,2) NOT NULL,
    freight REAL NULL,

    -- قيد مركب عشان نمنع تكرار نفس المنتج في نفس الأوردر ونعمل UPSERT
    CONSTRAINT uq_fact_order_product UNIQUE (order_id, product_key)
);

-- 7. تعبئة جدول التاريخ (من 1996 إلى 2030)
INSERT INTO dim_date (
    date_key, full_date, day_of_week, day_name, day_of_month,
    month_number, month_name, quarter, year, is_weekend
)
SELECT 
    TO_CHAR(d, 'YYYYMMDD')::INT AS date_key,
    d AS full_date,
    EXTRACT(ISODOW FROM d)::SMALLINT AS day_of_week,
    TRIM(TO_CHAR(d, 'Day')) AS day_name,
    EXTRACT(DAY FROM d)::SMALLINT AS day_of_month,
    EXTRACT(MONTH FROM d)::SMALLINT AS month_number,
    TRIM(TO_CHAR(d, 'Month')) AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT AS quarter,
    EXTRACT(YEAR FROM d)::SMALLINT AS year,
    CASE WHEN EXTRACT(ISODOW FROM d) IN (6, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM generate_series('1996-01-01'::TIMESTAMP, '2030-12-31'::TIMESTAMP, '1 day'::INTERVAL) AS d
ON CONFLICT (date_key) DO NOTHING;