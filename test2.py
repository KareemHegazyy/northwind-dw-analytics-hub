# ==============================================================================
# DAY 2: End-to-End Database Discovery, Analytics & HTML Report Generation
# ==============================================================================
#
# [INSTRUCTOR STORYLINE - START WITH THE END GOAL]:
# "Before writing a single line of SQL or Python, a real data analyst always
#  starts by asking: 'What does the final report look like for the manager?'
#
#  OUR FINAL GOAL (Simple HTML Executive Report):
#  We want to deliver a clean web page (northwind_report.html) showing:
#    1. Top KPI Cards: Total Net Revenue, Total Orders, Average Order Value (AOV).
#    2. Revenue by Product Category (Table + Chart).
#    3. Top 5 Countries by Sales (Table).
#    4. Top 3 Performing Employees (Table).
#
#  Now let's work backwards: How do we explore the 'northwind_psql' database,
#  find which tables hold those columns, join them, verify every step with
#  print statements, and generate the HTML report?"
# ==============================================================================

import base64
from datetime import datetime
from io import BytesIO
from pathlib import Path
import threading
import time

from flask import Flask, Response
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns
from sqlalchemy import create_engine, text

# ------------------------------------------------------------------------------
# STEP 1: Connect to PostgreSQL (northwind_psql)
# ------------------------------------------------------------------------------
DB_USER = "postgres"
DB_PASS = "1234"  # <-- REPLACE WITH YOUR POSTGRESQL PASSWORD
DB_HOST = "localhost"
DB_PORT = "5432"
DB_NAME = "NorthWind"

CONNECTION_URI = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(CONNECTION_URI)

print("=" * 70)
print("STEP 1: CONNECTION CHECK")
print("=" * 70)
with engine.connect() as conn:
  db_version = conn.execute(text("SELECT version();")).fetchone()[0]
  print("Connected to:", db_version.split(",")[0])


# ------------------------------------------------------------------------------
# STEP 2: Database Discovery - How to Open & Inspect Every Table for Columns
# ------------------------------------------------------------------------------
# [What the code does]: Queries PostgreSQL's built-in 'information_schema' to list
#   every table and every column name + data type inside 'northwind_psql'.
# [Analytical Thinking]: When you join a new company, nobody hands you a map.
#   You inspect the schema first to locate where 'prices', 'dates', 'countries',
#   and 'categories' live, and find the ID columns that connect them.

print("\n" + "=" * 70)
print("STEP 2: DISCOVERING ALL TABLES & COLUMNS IN 'northwind_psql'")
print("=" * 70)

schema_query = """
SELECT 
    table_name, 
    column_name, 
    data_type
FROM information_schema.columns
WHERE table_schema = 'public'
ORDER BY table_name, ordinal_position;
"""
df_schema = pd.read_sql(schema_query, engine)
# print("=" * 70)
# print(df_schema)
# print("=" * 70)


print("----------------------------------------------------")
# Print all available table names
all_tables = df_schema["table_name"].unique()
print(f"Total Tables Found ({len(all_tables)}): {list(all_tables)}\n")

# Print columns for the key tables we need for our report
target_tables = [
    "orders",
    "order_details",
    "products",
    "categories",
    "customers",
    "employees",
]
for tbl in target_tables:
  cols = df_schema[df_schema["table_name"] == tbl][["column_name", "data_type"]]
  col_list = [f"{row.column_name} ({row.data_type})" for _, row in cols.iterrows()]
  print(f"Table [{tbl}]: {', '.join(col_list)}")
print("----------------------------------------------------")

# [Instructor Highlight for Students]:
# Look at the output above and trace the keys (the bridges between tables):
# - orders.order_id        <---> order_details.order_id
# - order_details.product_id <---> products.product_id
# - products.category_id   <---> categories.category_id
# - orders.customer_id     <---> customers.customer_id
# - orders.employee_id     <---> employees.employee_id


# ------------------------------------------------------------------------------
# STEP 3: Pull & Combine the Required Columns via SQL JOIN
# ------------------------------------------------------------------------------
# [What the code does]: Joins the 6 tables and calculates 'net_revenue' per line item.
# [Analytical Thinking]: Let PostgreSQL do the heavy lifting of joining tables,
#   and bring only the clean analytical columns into Python.

print("\n" + "=" * 70)
print("STEP 3: FETCHING JOINED DATA FOR ANALYTICS")
print("=" * 70)

analytical_query = """
SELECT 
    o.order_id,
    o.order_date,
    c.company_name AS customer,
    c.country AS country,
    e.first_name || ' ' || e.last_name AS employee_name,
    cat.category_name,
    p.product_name,
    od.unit_price,
    od.quantity,
    od.discount,
    ROUND((od.unit_price * od.quantity * (1 - od.discount))::numeric, 2) AS net_revenue
FROM public.orders o
JOIN public.order_details od ON o.order_id = od.order_id
JOIN public.products p       ON od.product_id = p.product_id
JOIN public.categories cat   ON p.category_id = cat.category_id
JOIN public.customers c      ON o.customer_id = c.customer_id
JOIN public.employees e      ON o.employee_id = e.employee_id;
"""

# ------------------------------------------------------------------------------
# STEP 4, 5 & 6: Live Report Builder Function (KPIs, Aggregations, Chart & HTML)
# ------------------------------------------------------------------------------
# [What the code does]: Encapsulates metric calculations, Seaborn Base64 chart
#   generation, and 'northwind_report.html' creation so it can run on startup
#   and whenever database changes are detected.

BASE_DIR = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
HOME_HTML_FILE = "home.html"
REPORT_HTML_FILE = "northwind_report.html"
PORT = 5001
POLL_INTERVAL_SEC = 10
STOP_AUTO_SYNC = False

DEFAULT_HOME_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Northwind Analytics - Home</title>
    <style>
        body {
            font-family: 'Segoe UI', Arial, sans-serif;
            background: #f4f6f9;
            margin: 0;
            display: flex;
            justify-content: center;
            align-items: center;
            min-height: 100vh;
            color: #222;
        }
        .card {
            background: #fff;
            padding: 45px;
            border-radius: 12px;
            box-shadow: 0 6px 18px rgba(0, 0, 0, 0.08);
            text-align: center;
            max-width: 460px;
            width: 90%;
        }
        h1 {
            color: #1b365d;
            margin-bottom: 12px;
        }
        p {
            color: #64748b;
            margin-bottom: 28px;
            line-height: 1.6;
        }
        .btn-dashboard {
            display: inline-block;
            text-decoration: none;
            background: #1b365d;
            color: #fff;
            padding: 14px 28px;
            border-radius: 8px;
            font-size: 16px;
            font-weight: bold;
        }
        .btn-dashboard:hover {
            background: #e15f41;
        }
    </style>
</head>
<body>
    <div class="card">
        <h1>Northwind Executive Portal</h1>
        <p>Sales performance summary generated directly from PostgreSQL.</p>
        <a href="/dashboard" class="btn-dashboard">Dashboard</a>
    </div>
</body>
</html>
"""


def generate_dashboard_report(verbose: bool = True) -> Path:
  """Pulls latest joined rows, computes KPIs & tables, builds Base64 chart, and writes HTML."""
  df = pd.read_sql(analytical_query, engine)

  if verbose:
    # Print 1: Shape (How many rows and columns did we get?)
    print(f"1) Dataset Shape: {df.shape[0]} rows x {df.shape[1]} columns")

    # Print 2: First 5 rows (Does the joined data look right?)
    print("\n2) Sample 5 Rows:")
    print(df[["order_id", "order_date", "country", "category_name", "net_revenue"]].head())

    # Print 3: Data Quality Check (Are there any missing values?)
    print("\n3) Missing Values per Column:")
    print(
        df.isnull().sum()[df.isnull().sum() > 0]
        if df.isnull().sum().sum() > 0
        else "Zero missing values!"
    )

    # --------------------------------------------------------------------------
    # STEP 4: Compute Executive KPIs & Group Aggregations (With Print Checks)
    # --------------------------------------------------------------------------
    print("\n" + "=" * 70)
    print("STEP 4: COMPUTING REPORT METRICS & AGGREGATIONS")
    print("=" * 70)

  # 4a. Headline KPIs
  total_revenue = df["net_revenue"].sum()
  total_orders = df["order_id"].nunique()
  avg_order_value = total_revenue / total_orders if total_orders > 0 else 0
  total_items_sold = df["quantity"].sum()

  if verbose:
    print(f"KPI 1 - Total Net Revenue   : ${total_revenue:,.2f}")
    print(f"KPI 2 - Total Unique Orders : {total_orders:,}")
    print(f"KPI 3 - Average Order Value : ${avg_order_value:,.2f}")
    print(f"KPI 4 - Total Units Sold    : {total_items_sold:,}")

  # 4b. Aggregation 1: Revenue & Orders by Category
  cat_summary = (
      df.groupby("category_name", as_index=False)
      .agg(
          total_orders=("order_id", "nunique"),
          units_sold=("quantity", "sum"),
          net_revenue=("net_revenue", "sum"),
      )
      .sort_values(by="net_revenue", ascending=False)
  )
  cat_summary["revenue_share_%"] = (
      (cat_summary["net_revenue"] / total_revenue * 100).round(1)
      if total_revenue > 0
      else 0
  )

  if verbose:
    print("\n--- Table 1: Performance by Product Category ---")
    print(cat_summary.to_string(index=False))

  # 4c. Aggregation 2: Top 5 Countries by Revenue
  country_summary = (
      df.groupby("country", as_index=False)
      .agg(total_orders=("order_id", "nunique"), net_revenue=("net_revenue", "sum"))
      .sort_values(by="net_revenue", ascending=False)
      .head(5)
  )

  if verbose:
    print("\n--- Table 2: Top 5 Countries by Revenue ---")
    print(country_summary.to_string(index=False))

  # 4d. Aggregation 3: Top 3 Employees by Sales
  emp_summary = (
      df.groupby("employee_name", as_index=False)
      .agg(orders_handled=("order_id", "nunique"), net_revenue=("net_revenue", "sum"))
      .sort_values(by="net_revenue", ascending=False)
      .head(3)
  )

  if verbose:
    print("\n--- Table 3: Top 3 Performing Employees ---")
    print(emp_summary.to_string(index=False))

  # --------------------------------------------------------------------------
  # STEP 5: Create Visual Chart & Convert to Base64 Image for HTML Embedding
  # --------------------------------------------------------------------------
  # [What the code does]: Draws a Seaborn bar chart and saves it into memory as a
  #   Base64 string so the final HTML file is 100% self-contained (no external PNGs).

  plt.figure(figsize=(9, 4.5))
  sns.barplot(
      data=cat_summary, x="net_revenue", y="category_name", palette="Blues_r"
  )
  plt.title("Net Revenue by Product Category ($)", fontsize=13, fontweight="bold")
  plt.xlabel("Net Revenue ($)")
  plt.ylabel("")
  plt.tight_layout()

  buffer = BytesIO()
  plt.savefig(buffer, format="png", dpi=120)
  buffer.seek(0)
  chart_base64 = base64.b64encode(buffer.read()).decode("utf-8")
  plt.close()

  # --------------------------------------------------------------------------
  # STEP 6: Generate the Final Standalone HTML Report ('northwind_report.html')
  # --------------------------------------------------------------------------
  last_updated = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

  html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="{POLL_INTERVAL_SEC}">
    <title>Northwind Executive Sales Report</title>
    <style>
        body {{ font-family: 'Segoe UI', Arial, sans-serif; background: #f4f6f9; color: #222; margin: 0; padding: 30px; }}
        .container {{ max-width: 1000px; margin: auto; background: #fff; padding: 30px; border-radius: 10px; box-shadow: 0 4px 12px rgba(0,0,0,0.08); }}
        .top-bar {{ display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; }}
        .badge {{ background: #eef2ff; color: #1b365d; padding: 6px 12px; border-radius: 20px; font-size: 12px; font-weight: 600; }}
        .home-btn {{ text-decoration: none; background: #1b365d; color: #fff; padding: 7px 14px; border-radius: 6px; font-size: 13px; font-weight: 600; }}
        .home-btn:hover {{ background: #e15f41; }}
        h1 {{ color: #1b365d; border-bottom: 3px solid #e15f41; padding-bottom: 10px; margin: 0; }}
        h2 {{ color: #1b365d; margin-top: 30px; }}
        .kpi-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 15px; margin: 25px 0; }}
        .kpi-card {{ background: #f8fafc; border-left: 5px solid #1b365d; padding: 15px; border-radius: 6px; }}
        .kpi-title {{ font-size: 13px; color: #64748b; text-transform: uppercase; }}
        .kpi-value {{ font-size: 24px; font-weight: bold; color: #0f172a; margin-top: 5px; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 15px; }}
        th, td {{ padding: 12px; text-align: left; border-bottom: 1px solid #e2e8f0; }}
        th {{ background-color: #1b365d; color: white; }}
        tr:hover {{ background-color: #f1f5f9; }}
        .chart-box {{ text-align: center; margin: 25px 0; }}
        .two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 25px; }}
    </style>
</head>
<body>
<div class="container">
    <div class="top-bar">
        <h1>Northwind Executive Sales Report</h1>
        <div style="display:flex; gap:10px; align-items:center; flex-wrap:wrap;">
            <span class="badge">Auto-sync: {POLL_INTERVAL_SEC}s | Updated: {last_updated}</span>
            <a href="/" class="home-btn">&larr; Home</a>
        </div>
    </div>
    <p>Live analytical summary generated directly from PostgreSQL (<code>northwind_psql</code>).</p>

    <div class="kpi-grid">
        <div class="kpi-card">
            <div class="kpi-title">Total Net Revenue</div>
            <div class="kpi-value">${total_revenue:,.2f}</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Total Orders</div>
            <div class="kpi-value">{total_orders:,}</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Avg Order Value</div>
            <div class="kpi-value">${avg_order_value:,.2f}</div>
        </div>
        <div class="kpi-card">
            <div class="kpi-title">Units Sold</div>
            <div class="kpi-value">{total_items_sold:,}</div>
        </div>
    </div>

    <h2>1. Revenue Breakdown by Product Category</h2>
    <div class="chart-box">
        <img src="data:image/png;base64,{chart_base64}" alt="Category Revenue Chart" style="max-width:100%;">
    </div>
    {cat_summary.to_html(index=False, float_format=lambda x: f"{x:,.2f}")}

    <div class="two-col">
        <div>
            <h2>2. Top 5 Countries</h2>
            {country_summary.to_html(index=False, float_format=lambda x: f"{x:,.2f}")}
        </div>
        <div>
            <h2>3. Top 3 Employees</h2>
            {emp_summary.to_html(index=False, float_format=lambda x: f"{x:,.2f}")}
        </div>
    </div>
</div>
</body>
</html>
"""

  out_path = BASE_DIR / REPORT_HTML_FILE
  with open(out_path, "w", encoding="utf-8") as f:
    f.write(html_content)

  if verbose:
    print("\n" + "=" * 70)
    print(f"SUCCESS! Open '{out_path.name}' in your browser to view the live dashboard.")
    print("=" * 70)

  return out_path


# ==============================================================================
# AUTO-SYNC WORKER (مراقبة تغييرات قاعدة البيانات وتحديث التقرير في الخلفية)
# ==============================================================================
def get_db_signature() -> tuple:
  """Lightweight DB signature to detect inserts, updates, or deletes."""
  sig_query = text("""
        SELECT
            (SELECT COALESCE(MAX(order_id), 0) FROM public.orders),
            (SELECT COUNT(*) FROM public.orders),
            (SELECT COUNT(*) FROM public.order_details),
            (SELECT COALESCE(SUM(unit_price * quantity * (1 - discount)), 0)::numeric(18,2)
             FROM public.order_details);
    """)
  with engine.connect() as conn:
    return conn.execute(sig_query).fetchone()


def auto_sync_worker(initial_sig: tuple):
  """Background daemon loop that regenerates northwind_report.html on DB changes."""
  global STOP_AUTO_SYNC
  STOP_AUTO_SYNC = False
  last_sig = initial_sig

  while not STOP_AUTO_SYNC:
    try:
      sig = get_db_signature()
      if sig != last_sig:
        out_path = generate_dashboard_report(verbose=False)
        last_sig = sig
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        print(f"[{now_str}] DB change detected -> updated {out_path.name}")
    except Exception as exc:
      print(f"[Auto-Sync Error] {exc}")

    for _ in range(POLL_INTERVAL_SEC * 10):
      if STOP_AUTO_SYNC:
        break
      time.sleep(0.1)


# ==============================================================================
# FUNCTION LAYER & URL LAYER (تقسيمة URL -> Function -> Frontend بـ Flask)
# ==============================================================================
app = Flask(__name__)


def ensure_home_html() -> Path:
  """Ensures home.html exists in BASE_DIR."""
  home_path = BASE_DIR / HOME_HTML_FILE
  if not home_path.exists():
    home_path.write_text(DEFAULT_HOME_HTML, encoding="utf-8")
  return home_path


def home_page():
  """Frontend handler serving the landing page with the Dashboard button."""
  home_path = ensure_home_html()
  return Response(
      home_path.read_text(encoding="utf-8"), status=200, mimetype="text/html"
  )


def dashboard_page():
  """Frontend handler serving the generated Northwind HTML report."""
  report_path = BASE_DIR / REPORT_HTML_FILE
  if not report_path.exists():
    report_path = generate_dashboard_report(verbose=False)
  return Response(
      report_path.read_text(encoding="utf-8"), status=200, mimetype="text/html"
  )


@app.route("/")
def url_home():
  return home_page()


@app.route("/dashboard")
def url_dashboard():
  return dashboard_page()


# ==============================================================================
# INITIAL GENERATION + BACKGROUND SYNC + FLASK SERVER
# ==============================================================================
ensure_home_html()
initial_signature = get_db_signature()
generate_dashboard_report(verbose=True)

threading.Thread(
    target=auto_sync_worker, args=(initial_signature,), daemon=True
).start()

print(f"Open: http://127.0.0.1:{PORT}/")
app.run(host="127.0.0.1", port=PORT, debug=False)