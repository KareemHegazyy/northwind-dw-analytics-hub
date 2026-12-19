Northwind Analytics Hub | End-to-End Data Engineering Pipeline

An end-to-end Data Engineering & Business Intelligence project built on the classic Northwind dataset. The pipeline extracts transactional data from a PostgreSQL OLTP database, orchestrates automated ETL workflows using Apache Airflow, loads the data into a Star Schema Data Warehouse, and serves an interactive executive dashboard via Plotly & Flask.

Architecture & Data Flow

+-------------------+      +----------------------+      +-----------------------+      +-------------------------+
| PostgreSQL (OLTP) | ---> | Apache Airflow (ETL) | ---> | Star Schema DW        | ---> | Plotly & Flask Web App  |
| Raw Transactions  |      | Automated DAGs       |      | Fact & Dim Tables     |      | Interactive Dashboard   |
+-------------------+      +----------------------+      +-----------------------+      +-------------------------+


Dashboard Preview

Dark-themed, compact 3x2 executive layout designed for zero-clutter readability and fast decision-making.

Key Business Insights

From the 830 orders (51,317 units sold) analyzed in the warehouse:

Total Net Revenue: $1,265,793 (after $88,666 in discounts).

Average Order Value (AOV): $1,525.05 — indicating strong B2B wholesale order patterns.

Growth Trajectory: Consistent upward revenue trend from July 1996 to early 1998, peaking above $120k/month (with the final month annotated as a partial month to prevent misinterpretation).

Top Categories: Beverages (21.2%) and Dairy Products (18.5%) drive nearly 40% of total revenue.

Star Product: Côte de Blaye leads all products by a wide margin, generating close to $140k on its own.

Shipping Reliability: Overall late order rate is 4.5% (37 late orders). Federal Shipping performs best with only 9 late deliveries, while United Package handles the highest volume with 16 late orders.

Top Markets: USA and Germany dominate international sales, followed by Austria, Brazil, and France.

Top Sales Contributors: The top 3 employees (Margaret Peacock 25.3%, Janet Leverling 22%, Nancy Davolio 20.9%) account for over 68% of the top-5 sales share.

Project Structure

northwind-dw-analytics-hub/
├── dags/                      # Apache Airflow DAGs for ETL orchestration
├── analysis_notebook.ipynb    # Data transformations, KPIs & Plotly dashboard generation
├── app.py                     # Flask web server hosting the portal and dashboard
├── index.html                 # Dark-themed executive landing portal
├── dashboard_report.html      # Auto-generated interactive Plotly dashboard
├── dashboard_preview.png      # Dashboard screenshot for documentation
├── schema_dw.sql              # Star Schema Data Warehouse DDL scripts
└── README.md                  # Project documentation


Tech Stack & Tools

Database & Modeling: PostgreSQL (OLTP & OLAP Star Schema)

Orchestration: Apache Airflow

Data Processing & Visualization: Python (pandas, plotly)

Web Serving: Flask, HTML5, CSS3

Environment: Linux (WSL Ubuntu)

How to Run Locally

Clone the repository:

git clone https://github.com/YOUR_USERNAME/northwind-dw-analytics-hub.git
cd northwind-dw-analytics-hub


Set up the Data Warehouse schema:
Run schema_dw.sql in PostgreSQL to create the fact and dimension tables.

Run the ETL Pipeline:
Trigger the DAG inside the dags/ folder using Apache Airflow to populate the warehouse.

Generate the Dashboard:
Open and run analysis_notebook.ipynb to query the warehouse and export dashboard_report.html.

Launch the Flask Portal:

python app.py


Open http://127.0.0.1:5001 in your browser.

Author

Kareem Mohamed Hegazy

Connect with me on LinkedIn | Explore more on GitHub
