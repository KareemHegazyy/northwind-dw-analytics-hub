-- 1. تعبئة dim_customers
INSERT INTO dim_customers (
    customer_id, company_name, contact_name, contact_title,
    city, region, postal_code, country, customer_demographic
)
SELECT 
    c.customer_id, c.company_name, c.contact_name, c.contact_title,
    c.city, c.region, c.postal_code, c.country,
    STRING_AGG(cd.customer_desc, ', ')
FROM nw_source.customers c
LEFT JOIN nw_source.customer_customer_demo ccd ON c.customer_id = ccd.customer_id
LEFT JOIN nw_source.customer_demographics cd ON ccd.customer_type_id = cd.customer_type_id
GROUP BY 
    c.customer_id, c.company_name, c.contact_name, c.contact_title,
    c.city, c.region, c.postal_code, c.country;

-- 2. تعبئة dim_employees
INSERT INTO dim_employees (
    employee_id, first_name, last_name, title, birth_date, hire_date,
    city, region, country, reports_to_name, employee_territories
)
SELECT 
    e.employee_id, e.first_name, e.last_name, e.title,
    e.birth_date, e.hire_date,
    e.city, e.region, e.country,
    COALESCE(m.first_name || ' ' || m.last_name, 'No Manager'),
    STRING_AGG(TRIM(t.territory_description), ', ')
FROM nw_source.employees e
LEFT JOIN nw_source.employees m ON e.reports_to = m.employee_id
LEFT JOIN nw_source.employee_territories et ON e.employee_id = et.employee_id
LEFT JOIN nw_source.territories t ON et.territory_id = t.territory_id
GROUP BY 
    e.employee_id, e.first_name, e.last_name, e.title, e.birth_date, e.hire_date,
    e.city, e.region, e.country, m.first_name, m.last_name;

-- 3. تعبئة dim_products
INSERT INTO dim_products (
    product_id, product_name, category_name, category_description,
    quantity_per_unit, units_in_stock, units_on_order, reorder_level,
    discontinued_status, supplier_name, supplier_country
)
SELECT 
    p.product_id, p.product_name, c.category_name,
    c.description, p.quantity_per_unit,
    p.units_in_stock, p.units_on_order, p.reorder_level, p.discontinued,
    s.company_name, s.country
FROM nw_source.products p
LEFT JOIN nw_source.categories c ON p.category_id = c.category_id
LEFT JOIN nw_source.suppliers s ON p.supplier_id = s.supplier_id;

-- 4. تعبئة dim_shippers
INSERT INTO dim_shippers (shipper_id, company_name, phone)
SELECT shipper_id, company_name, phone
FROM nw_source.shippers;

-- 5. تعبئة fact_sales
INSERT INTO fact_sales (
    order_id, customer_key, employee_key, product_key, shipper_key,
    order_date_key, required_date_key, shipped_date_key,
    unit_price, quantity, discount,
    gross_amount, discount_amount, net_amount, freight
)
SELECT 
    o.order_id,
    dc.customer_key,
    de.employee_key,
    dp.product_key,
    ds.shipper_key,
    TO_CHAR(o.order_date, 'YYYYMMDD')::INT,
    TO_CHAR(o.required_date, 'YYYYMMDD')::INT,
    TO_CHAR(o.shipped_date, 'YYYYMMDD')::INT,
    od.unit_price,
    od.quantity,
    od.discount,
    (od.unit_price * od.quantity)::NUMERIC(18,2),
    ((od.unit_price * od.quantity) * od.discount)::NUMERIC(18,2),
    ((od.unit_price * od.quantity) * (1 - od.discount))::NUMERIC(18,2),
    o.freight / COUNT(*) OVER(PARTITION BY o.order_id)
FROM nw_source.order_details od
INNER JOIN nw_source.orders o ON od.order_id = o.order_id
INNER JOIN dim_customers dc ON o.customer_id = dc.customer_id
INNER JOIN dim_employees de ON o.employee_id = de.employee_id
INNER JOIN dim_products dp ON od.product_id = dp.product_id
LEFT JOIN dim_shippers ds ON o.ship_via = ds.shipper_id;




SELECT 
    (SELECT COUNT(*) FROM nw_source.order_details) AS source_rows,
    (SELECT COUNT(*) FROM fact_sales) AS dw_fact_rows,
    (SELECT SUM(net_amount) FROM fact_sales) AS total_net_sales;

-- (اختياري) حذف السيرفر الخارجي بعد انتهاء نقل البيانات
-- DROP SERVER nw_server CASCADE;
-- DROP SCHEMA nw_source CASCADE;