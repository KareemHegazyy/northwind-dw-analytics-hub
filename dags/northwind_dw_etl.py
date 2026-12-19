# ==============================================================================
# APACHE AIRFLOW DAG: Northwind Star Schema Data Warehouse ETL (UPSERT)
# ==============================================================================

from datetime import datetime, timedelta
import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.operators.python import PythonOperator

# ------------------------------------------------------------------------------
# STEP 0: Database Settings & Staging Directory
# ------------------------------------------------------------------------------
WINDOWS_HOST_IP = "172.31.0.1"

SOURCE_DB_CONFIG = {
    "host": WINDOWS_HOST_IP,
    "port": 5432,
    "dbname": "NorthWind",
    "user": "postgres",
    "password": "1234"
}

TARGET_DB_CONFIG = {
    "host": WINDOWS_HOST_IP,
    "port": 5432,
    "dbname": "DataWareHouse",
    "user": "postgres",
    "password": "1234"
}

BATCH_SIZE = 500
STAGING_DIR = "/tmp/nw_dw_staging"
os.makedirs(STAGING_DIR, exist_ok=True)


def fetch_in_batches(cursor, query, columns):
    cursor.execute(query)
    all_rows = []
    while True:
        rows = cursor.fetchmany(BATCH_SIZE)
        if not rows:
            break
        all_rows.extend(rows)
    return pd.DataFrame(all_rows, columns=columns)


# ------------------------------------------------------------------------------
# TASK 1: EXTRACT (From NorthWind Source Database)
# ------------------------------------------------------------------------------
def extract_from_northwind():
    conn = psycopg2.connect(**SOURCE_DB_CONFIG)

    # 1. Customers + Demographics
    with conn.cursor(name="cur_customers") as cur:
        q_cust = """
            SELECT 
                c.customer_id, c.company_name, c.contact_name, c.contact_title,
                c.city, c.region, c.postal_code, c.country,
                STRING_AGG(cd.customer_desc, ', ') AS customer_demographic
            FROM public.customers c
            LEFT JOIN public.customer_customer_demo ccd ON c.customer_id = ccd.customer_id
            LEFT JOIN public.customer_demographics cd ON ccd.customer_type_id = cd.customer_type_id
            GROUP BY 
                c.customer_id, c.company_name, c.contact_name, c.contact_title,
                c.city, c.region, c.postal_code, c.country;
        """
        df_cust = fetch_in_batches(cur, q_cust, [
            "customer_id", "company_name", "contact_name", "contact_title",
            "city", "region", "postal_code", "country", "customer_demographic"
        ])
        df_cust.to_csv(f"{STAGING_DIR}/raw_customers.csv", index=False)

    # 2. Employees + Manager + Territories
    with conn.cursor(name="cur_employees") as cur:
        q_emp = """
            SELECT 
                e.employee_id, e.first_name, e.last_name, e.title,
                e.birth_date, e.hire_date, e.city, e.region, e.country,
                COALESCE(m.first_name || ' ' || m.last_name, 'No Manager') AS reports_to_name,
                STRING_AGG(TRIM(t.territory_description), ', ') AS employee_territories
            FROM public.employees e
            LEFT JOIN public.employees m ON e.reports_to = m.employee_id
            LEFT JOIN public.employee_territories et ON e.employee_id = et.employee_id
            LEFT JOIN public.territories t ON et.territory_id = t.territory_id
            GROUP BY 
                e.employee_id, e.first_name, e.last_name, e.title,
                e.birth_date, e.hire_date, e.city, e.region, e.country,
                m.first_name, m.last_name;
        """
        df_emp = fetch_in_batches(cur, q_emp, [
            "employee_id", "first_name", "last_name", "title", "birth_date", "hire_date",
            "city", "region", "country", "reports_to_name", "employee_territories"
        ])
        df_emp.to_csv(f"{STAGING_DIR}/raw_employees.csv", index=False)

    # 3. Products + Categories + Suppliers
    with conn.cursor(name="cur_products") as cur:
        q_prod = """
            SELECT 
                p.product_id, p.product_name, c.category_name,
                c.description AS category_description, p.quantity_per_unit,
                p.units_in_stock, p.units_on_order, p.reorder_level, p.discontinued,
                s.company_name AS supplier_name, s.country AS supplier_country
            FROM public.products p
            LEFT JOIN public.categories c ON p.category_id = c.category_id
            LEFT JOIN public.suppliers s ON p.supplier_id = s.supplier_id;
        """
        df_prod = fetch_in_batches(cur, q_prod, [
            "product_id", "product_name", "category_name", "category_description",
            "quantity_per_unit", "units_in_stock", "units_on_order", "reorder_level",
            "discontinued_status", "supplier_name", "supplier_country"
        ])
        df_prod.to_csv(f"{STAGING_DIR}/raw_products.csv", index=False)

    # 4. Shippers
    with conn.cursor(name="cur_shippers") as cur:
        q_ship = "SELECT shipper_id, company_name, phone FROM public.shippers;"
        df_ship = fetch_in_batches(cur, q_ship, ["shipper_id", "company_name", "phone"])
        df_ship.to_csv(f"{STAGING_DIR}/raw_shippers.csv", index=False)

    # 5. Orders & Order Details
    with conn.cursor(name="cur_sales") as cur:
        q_sales = """
            SELECT 
                o.order_id, o.customer_id, o.employee_id, od.product_id, o.ship_via,
                o.order_date, o.required_date, o.shipped_date,
                od.unit_price, od.quantity, od.discount, o.freight
            FROM public.order_details od
            INNER JOIN public.orders o ON od.order_id = o.order_id;
        """
        df_sales = fetch_in_batches(cur, q_sales, [
            "order_id", "customer_id", "employee_id", "product_id", "ship_via",
            "order_date", "required_date", "shipped_date",
            "unit_price", "quantity", "discount", "freight"
        ])
        df_sales.to_csv(f"{STAGING_DIR}/raw_sales.csv", index=False)

    conn.close()
    print(f"Extraction complete! Extracted {len(df_sales)} sales line items.")


# ------------------------------------------------------------------------------
# TASK 2: TRANSFORM (Clean, Generate Date Dim, & Calculate Star Schema Measures)
# ------------------------------------------------------------------------------
def transform_dw_data():
    # 1. Generate DIM_DATE (1996-01-01 to 2030-12-31)
    dates = pd.date_range(start="1996-01-01", end="2030-12-31", freq="D")
    df_date = pd.DataFrame({
        "date_key": dates.strftime("%Y%m%d").astype(int),
        "full_date": dates,
        "day_of_week": dates.isocalendar().day.astype(int),
        "day_name": dates.strftime("%A"),
        "day_of_month": dates.day,
        "month_number": dates.month,
        "month_name": dates.strftime("%B"),
        "quarter": dates.quarter,
        "year": dates.year,
        "is_weekend": dates.isocalendar().day.isin([6, 7])
    })
    df_date.to_csv(f"{STAGING_DIR}/clean_date.csv", index=False)

    # 2. Clean Dimensions
    for name in ["customers", "employees", "products", "shippers"]:
        df = pd.read_csv(f"{STAGING_DIR}/raw_{name}.csv")
        if name == "customers":
            df["customer_id"] = df["customer_id"].astype(str).str.strip()
        df.to_csv(f"{STAGING_DIR}/clean_{name}.csv", index=False)

    # 3. Transform Fact Sales
    df_sales = pd.read_csv(f"{STAGING_DIR}/raw_sales.csv")
    df_sales["customer_id"] = df_sales["customer_id"].astype(str).str.strip()
    df_sales["discount"] = df_sales["discount"].fillna(0.0)

    for col, key_col in [
        ("order_date", "order_date_key"),
        ("required_date", "required_date_key"),
        ("shipped_date", "shipped_date_key")
    ]:
        dt_series = pd.to_datetime(df_sales[col], errors="coerce")
        df_sales[key_col] = dt_series.dt.strftime("%Y%m%d")

    df_sales["gross_amount"] = (df_sales["unit_price"] * df_sales["quantity"]).round(2)
    df_sales["discount_amount"] = (df_sales["gross_amount"] * df_sales["discount"]).round(2)
    df_sales["net_amount"] = (df_sales["gross_amount"] - df_sales["discount_amount"]).round(2)

    order_item_counts = df_sales.groupby("order_id")["product_id"].transform("count")
    df_sales["allocated_freight"] = (df_sales["freight"] / order_item_counts).round(4)

    df_sales.to_csv(f"{STAGING_DIR}/clean_sales.csv", index=False)
    print("Transformation complete! All dimensions and fact measures prepared.")


# ------------------------------------------------------------------------------
# TASK 3: LOAD (Ensure Star Schema & UPSERT into DataWareHouse - No DROP!)
# ------------------------------------------------------------------------------
def load_to_datawarehouse():
    conn = psycopg2.connect(**TARGET_DB_CONFIG)
    cursor = conn.cursor()

    ddl_script = """
        CREATE TABLE IF NOT EXISTS dim_customers (
            customer_key SERIAL PRIMARY KEY,
            customer_id VARCHAR(10) NOT NULL UNIQUE,
            company_name VARCHAR(40) NOT NULL,
            contact_name VARCHAR(30) NULL,
            contact_title VARCHAR(30) NULL,
            city VARCHAR(15) NULL,
            region VARCHAR(15) NULL,
            postal_code VARCHAR(10) NULL,
            country VARCHAR(15) NULL,
            customer_demographic TEXT NULL
        );

        CREATE TABLE IF NOT EXISTS dim_employees (
            employee_key SERIAL PRIMARY KEY,
            employee_id INT NOT NULL UNIQUE,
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

        CREATE TABLE IF NOT EXISTS dim_products (
            product_key SERIAL PRIMARY KEY,
            product_id INT NOT NULL UNIQUE,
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

        CREATE TABLE IF NOT EXISTS dim_shippers (
            shipper_key SERIAL PRIMARY KEY,
            shipper_id INT NOT NULL UNIQUE,
            company_name VARCHAR(40) NOT NULL,
            phone VARCHAR(24) NULL
        );

        CREATE TABLE IF NOT EXISTS dim_date (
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

        CREATE TABLE IF NOT EXISTS fact_sales (
            order_detail_key SERIAL PRIMARY KEY,
            order_id INT NOT NULL,
            customer_key INT NOT NULL REFERENCES dim_customers(customer_key),
            employee_key INT NOT NULL REFERENCES dim_employees(employee_key),
            product_key INT NOT NULL REFERENCES dim_products(product_key),
            shipper_key INT NULL REFERENCES dim_shippers(shipper_key),
            order_date_key INT NOT NULL REFERENCES dim_date(date_key),
            required_date_key INT NULL REFERENCES dim_date(date_key),
            shipped_date_key INT NULL REFERENCES dim_date(date_key),
            unit_price REAL NOT NULL,
            quantity SMALLINT NOT NULL,
            discount REAL NOT NULL,
            gross_amount NUMERIC(18,2) NOT NULL,
            discount_amount NUMERIC(18,2) NOT NULL,
            net_amount NUMERIC(18,2) NOT NULL,
            freight REAL NULL,
            CONSTRAINT uq_fact_order_product UNIQUE (order_id, product_key)
        );
    """
    cursor.execute(ddl_script)

    def df_to_records(df):
        return df.where(pd.notnull(df), None).values.tolist()

    # 1. UPSERT Dimensions
    df_date = pd.read_csv(f"{STAGING_DIR}/clean_date.csv")
    execute_values(cursor, """
        INSERT INTO dim_date (
            date_key, full_date, day_of_week, day_name, day_of_month,
            month_number, month_name, quarter, year, is_weekend
        ) VALUES %s
        ON CONFLICT (date_key) DO NOTHING
    """, df_to_records(df_date), page_size=BATCH_SIZE)

    df_cust = pd.read_csv(f"{STAGING_DIR}/clean_customers.csv")
    execute_values(cursor, """
        INSERT INTO dim_customers (
            customer_id, company_name, contact_name, contact_title,
            city, region, postal_code, country, customer_demographic
        ) VALUES %s
        ON CONFLICT (customer_id) DO UPDATE SET
            company_name = EXCLUDED.company_name,
            contact_name = EXCLUDED.contact_name,
            contact_title = EXCLUDED.contact_title,
            city = EXCLUDED.city,
            region = EXCLUDED.region,
            postal_code = EXCLUDED.postal_code,
            country = EXCLUDED.country,
            customer_demographic = EXCLUDED.customer_demographic
    """, df_to_records(df_cust), page_size=BATCH_SIZE)

    df_emp = pd.read_csv(f"{STAGING_DIR}/clean_employees.csv")
    execute_values(cursor, """
        INSERT INTO dim_employees (
            employee_id, first_name, last_name, title, birth_date, hire_date,
            city, region, country, reports_to_name, employee_territories
        ) VALUES %s
        ON CONFLICT (employee_id) DO UPDATE SET
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            title = EXCLUDED.title,
            birth_date = EXCLUDED.birth_date,
            hire_date = EXCLUDED.hire_date,
            city = EXCLUDED.city,
            region = EXCLUDED.region,
            country = EXCLUDED.country,
            reports_to_name = EXCLUDED.reports_to_name,
            employee_territories = EXCLUDED.employee_territories
    """, df_to_records(df_emp), page_size=BATCH_SIZE)

    df_prod = pd.read_csv(f"{STAGING_DIR}/clean_products.csv")
    execute_values(cursor, """
        INSERT INTO dim_products (
            product_id, product_name, category_name, category_description,
            quantity_per_unit, units_in_stock, units_on_order, reorder_level,
            discontinued_status, supplier_name, supplier_country
        ) VALUES %s
        ON CONFLICT (product_id) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            category_name = EXCLUDED.category_name,
            category_description = EXCLUDED.category_description,
            quantity_per_unit = EXCLUDED.quantity_per_unit,
            units_in_stock = EXCLUDED.units_in_stock,
            units_on_order = EXCLUDED.units_on_order,
            reorder_level = EXCLUDED.reorder_level,
            discontinued_status = EXCLUDED.discontinued_status,
            supplier_name = EXCLUDED.supplier_name,
            supplier_country = EXCLUDED.supplier_country
    """, df_to_records(df_prod), page_size=BATCH_SIZE)

    df_ship = pd.read_csv(f"{STAGING_DIR}/clean_shippers.csv")
    execute_values(cursor, """
        INSERT INTO dim_shippers (shipper_id, company_name, phone) VALUES %s
        ON CONFLICT (shipper_id) DO UPDATE SET
            company_name = EXCLUDED.company_name,
            phone = EXCLUDED.phone
    """, df_to_records(df_ship), page_size=BATCH_SIZE)

    # 2. Lookup Surrogate Keys
    cursor.execute("SELECT TRIM(customer_id), customer_key FROM dim_customers;")
    cust_map = dict(cursor.fetchall())

    cursor.execute("SELECT employee_id, employee_key FROM dim_employees;")
    emp_map = dict(cursor.fetchall())

    cursor.execute("SELECT product_id, product_key FROM dim_products;")
    prod_map = dict(cursor.fetchall())

    cursor.execute("SELECT shipper_id, shipper_key FROM dim_shippers;")
    ship_map = dict(cursor.fetchall())

    # 3. Map Keys & Bulk UPSERT FACT_SALES
    df_sales = pd.read_csv(f"{STAGING_DIR}/clean_sales.csv")
    df_sales["customer_key"] = df_sales["customer_id"].map(cust_map)
    df_sales["employee_key"] = df_sales["employee_id"].map(emp_map)
    df_sales["product_key"] = df_sales["product_id"].map(prod_map)
    df_sales["shipper_key"] = df_sales["ship_via"].map(ship_map)

    for key_col in ["shipper_key", "order_date_key", "required_date_key", "shipped_date_key"]:
        df_sales[key_col] = pd.to_numeric(df_sales[key_col], errors="coerce").astype("Int64")

    fact_cols = [
        "order_id", "customer_key", "employee_key", "product_key", "shipper_key",
        "order_date_key", "required_date_key", "shipped_date_key",
        "unit_price", "quantity", "discount",
        "gross_amount", "discount_amount", "net_amount", "allocated_freight"
    ]
    fact_records = df_sales[fact_cols].astype(object).where(pd.notnull(df_sales[fact_cols]), None).values.tolist()

    execute_values(cursor, """
        INSERT INTO fact_sales (
            order_id, customer_key, employee_key, product_key, shipper_key,
            order_date_key, required_date_key, shipped_date_key,
            unit_price, quantity, discount,
            gross_amount, discount_amount, net_amount, freight
        ) VALUES %s
        ON CONFLICT (order_id, product_key) DO UPDATE SET
            customer_key = EXCLUDED.customer_key,
            employee_key = EXCLUDED.employee_key,
            shipper_key = EXCLUDED.shipper_key,
            order_date_key = EXCLUDED.order_date_key,
            required_date_key = EXCLUDED.required_date_key,
            shipped_date_key = EXCLUDED.shipped_date_key,
            unit_price = EXCLUDED.unit_price,
            quantity = EXCLUDED.quantity,
            discount = EXCLUDED.discount,
            gross_amount = EXCLUDED.gross_amount,
            discount_amount = EXCLUDED.discount_amount,
            net_amount = EXCLUDED.net_amount,
            freight = EXCLUDED.freight
    """, fact_records, page_size=BATCH_SIZE)

    conn.commit()
    cursor.close()
    conn.close()
    print(f"Load complete! Successfully UPSERTED {len(fact_records)} rows into DataWareHouse.fact_sales.")


# ------------------------------------------------------------------------------
# STEP 1: Define the Airflow DAG & Schedule
# ------------------------------------------------------------------------------
default_args = {
    "owner": "kareem_hegazy",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="northwind_star_schema_etl",
    description="ETL Pipeline from NorthWind to DataWareHouse Star Schema (UPSERT)",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="30 14 * * *",
    catchup=False,
    tags=["northwind", "datawarehouse", "etl", "upsert"],
) as dag:

    t1_extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_from_northwind,
    )

    t2_transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_dw_data,
    )

    t3_load = PythonOperator(
        task_id="load_data",
        python_callable=load_to_datawarehouse,
    )

    t1_extract >> t2_transform >> t3_load