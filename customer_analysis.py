# customer_analysis.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# --- Configuration ---
GCS_BUCKET = "gs://your-retail-bank-bucket"
LANDING_ZONE = f"{GCS_BUCKET}/landing_zone"
CURATED_ZONE = f"{GCS_BUCKET}/curated_data"
KPI_OUTPUT_ZONE = f"{GCS_BUCKET}/kpi_results"

# BigQuery details for loading final KPIs (optional, but highly recommended)
# Replace with your project and dataset
BIGQUERY_PROJECT = "innate-empire-477313-d4"
BIGQUERY_DATASET = "bank_analytics"


def initialize_spark():
    """Initializes the Spark Session."""
    spark = SparkSession.builder.appName("BankTransactionAnalysis") \
        .getOrCreate()
    return spark


def load_data(spark):
    """Loads all necessary CSV data from the landing zone."""
    try:
        df_customers = spark.read.csv(f"{LANDING_ZONE}/3_Customers.csv", header=True, inferSchema=True)
        df_products = spark.read.csv(f"{LANDING_ZONE}/2_Products.csv", header=True, inferSchema=True)
        df_accounts = spark.read.csv(f"{LANDING_ZONE}/4_Accounts.csv", header=True, inferSchema=True)
        df_branches = spark.read.csv(f"{LANDING_ZONE}/1_Branches.csv", header=True, inferSchema=True)
        df_transactions = spark.read.csv(f"{LANDING_ZONE}/5_Transactions.csv", header=True, inferSchema=True)

        # Convert transaction_date to DateType and transaction_amount to Decimal/Float
        df_transactions = df_transactions.withColumn("transaction_date", to_date(col("transaction_date"), "yyyy-MM-dd")) \
                                         .withColumn("transaction_amount", col("transaction_amount").cast("double"))
        
        return df_customers, df_products, df_accounts, df_branches, df_transactions
    except Exception as e:
        print(f"Error loading data: {e}")
        raise

def cleanse_and_model_data(df_customers, df_products, df_accounts, df_transactions, df_branches):
    """
    Performs data cleansing and joins datasets to create a unified view.
    Corresponds to Implementation Steps 1.1 - 1.4.
    """
    
    # 1.1 Customer Data Cleansing
    # Complete critical fields, remove duplicates, validate email/phone
    print("-> Cleansing Customer Data...")
    df_customers_clean = df_customers.dropna(subset=['customer_name', 'contact_details', 'email', 'phone_number']) \
                                      .dropDuplicates(['customer_id'])
    
    # Simple regex for email validation (can be more complex)
    EMAIL_REGEX = r"^\S+@\S+\.\S+$"
    df_customers_clean = df_customers_clean.filter(col("email").rlike(EMAIL_REGEX))
    
    # 1.2 Product Data Cleansing
    print("-> Cleansing Product Data...")
    df_products_clean = df_products.dropna(subset=['product_name', 'category'])
    
    # 1.3 Accounts Cleansing
    print("-> Cleansing Accounts Data...")
    df_accounts_clean = df_accounts.dropna(subset=['account_number', 'account_type', 'account_status'])
    
    # 1.4 Branches: Assuming minimal cleansing needed for Branches and Transactions
    df_branches_clean = df_branches
    df_transactions_clean = df_transactions.dropna(subset=['transaction_id', 'account_number', 'transaction_date', 'transaction_amount'])

    # --- Data Modeling: Create Unified Transaction View ---
    print("-> Creating Unified Transaction Data Model...")
    
    # Join 1: Transactions -> Accounts
    df_unified = df_transactions_clean.join(df_accounts_clean.select("account_number", "customer_id", "branch_id"), 
                                              on="account_number", how="inner")
    
    # Join 2: Unified -> Customers
    df_unified = df_unified.join(df_customers_clean.select("customer_id", "customer_name"), 
                                              on="customer_id", how="inner")
    
    # Join 3: Unified -> Branches
    df_unified = df_unified.join(df_branches_clean.select("branch_id", "branch_location"), 
                                              on="branch_id", how="left")
    
    # Join 4: Unified -> Products (Assuming transactions have a product_id/code)
    # NOTE: You may need to adjust the product key based on your actual schema
    if 'product_id' in df_transactions_clean.columns:
        df_unified = df_unified.join(df_products_clean.select("product_id", "product_name", "category"),
                                                on="product_id", how="left")
    
    # Write the Curated Data to GCS (Parquet for efficiency)
    df_unified.write.mode("overwrite").parquet(f"{CURATED_ZONE}/unified_transactions")
    print(f"-> Curated data saved to: {CURATED_ZONE}/unified_transactions")
    
    return df_unified


def calculate_kpis(df_unified):
    """
    Calculates the 5 specified KPIs using the unified transaction dataset.
    Corresponds to Implementation Steps 1 - 5 in the Data Engineering section.
    """
    print("--- Starting KPI Calculation ---")
    
    # 1. Top 5 Customers by Transaction Volume (Sum of amount)
    df_kpi_1 = df_unified.groupBy("customer_id", "customer_name") \
                         .agg(sum("transaction_amount").alias("total_volume_in_INR")) \
                         .orderBy(col("total_volume_in_INR").desc()) \
                         .limit(5)
    print("KPI 1: Top 5 Customers by Transaction Volume Calculated.")
    
    # 2. Monthly Transaction Trends per Branch (Count of transactions)
    df_kpi_2 = df_unified.withColumn("transaction_month", date_format(col("transaction_date"), "yyyy-MM")) \
                         .groupBy("branch_id", "branch_location", "transaction_month") \
                         .agg(count("*").alias("monthly_transaction_count")) \
                         .orderBy("branch_id", "transaction_month")
    print("KPI 2: Monthly Transaction Trends per Branch Calculated.")

    # 3. Product-wise Revenue Contribution (Sum of amount by category)
    df_kpi_3 = df_unified.groupBy("category") \
                         .agg(sum("transaction_amount").alias("total_revenue_in_INR")) \
                         .orderBy(col("total_revenue_in_INR").desc())
    print("KPI 3: Product-wise Revenue Contribution Calculated.")

    # 4. Inactive Accounts (No transactions in last 3 months)
    three_months_ago = date_sub(current_date(), 90)
    
    # Find all active accounts in the last 3 months
    df_active_accounts = df_unified.filter(col("transaction_date") >= three_months_ago) \
                                   .select("account_number").distinct()
    
    # Find all accounts in the system (from the cleansed accounts table, reload or pass it if available)
    # For simplicity, let's assume all accounts involved in the unified dataset are the target pool.
    df_all_accounts = df_unified.select("account_number", "customer_id").distinct()
    
    # Filter for accounts not in the active list
    df_kpi_4 = df_all_accounts.join(df_active_accounts, on="account_number", how="left_anti") \
                              .select("account_number", "customer_id")
    print("KPI 4: Inactive Accounts Calculated.")
    
    # 5. Suspicious Transactions (Amount > ₹1,00,000)
    SUSPICIOUS_THRESHOLD = 100000.00
    df_kpi_5 = df_unified.filter(col("transaction_amount") > SUSPICIOUS_THRESHOLD) \
                         .select("transaction_id", "transaction_date", "transaction_amount", "customer_id", "account_number") \
                         .orderBy(col("transaction_amount").desc())
    print("KPI 5: Suspicious Transactions Calculated.")
    
    # Return all KPI DataFrames
    return {
        "top_5_customers": df_kpi_1,
        "monthly_trends": df_kpi_2,
        "product_revenue": df_kpi_3,
        "inactive_accounts": df_kpi_4,
        "suspicious_transactions": df_kpi_5
    }


def write_kpis_to_gcs_and_bq(kpi_dataframes):
    """Writes the KPI results to GCS and loads them into BigQuery."""
    
    # Set up BigQuery writer configuration
    bq_temp_gcs_path = f"{GCS_BUCKET}/bq_temp"
    bq_writer_options = {
        "table": f"{BIGQUERY_PROJECT}:{BIGQUERY_DATASET}.", # Table name will be appended
        "temporaryGcsBucket": bq_temp_gcs_path,
        "project": BIGQUERY_PROJECT
    }

    for kpi_name, df in kpi_dataframes.items():
        # 1. Write to GCS (CSV for easy auditing/access)
        gcs_path = f"{KPI_OUTPUT_ZONE}/{kpi_name}"
        df.write.mode("overwrite").csv(gcs_path, header=True)
        print(f"-> KPI '{kpi_name}' saved to GCS: {gcs_path}")

        # 2. Write to BigQuery (Ideal for final reporting/BI tool integration)
        bq_table_name = f"kpi_{kpi_name}"
        df.write.format("bigquery") \
                .option("table", bq_table_name) \
                .options(**bq_writer_options) \
                .mode("overwrite") \
                .save()
        print(f"-> KPI '{kpi_name}' loaded into BigQuery table: {BIGQUERY_DATASET}.{bq_table_name}")


if __name__ == "__main__":
    spark = initialize_spark()
    
    # 1. Data Collection & Cleansing
    df_customers, df_products, df_accounts, df_branches, df_transactions = load_data(spark)
    
    # 2. Data Modeling & Curated Layer
    df_unified = cleanse_and_model_data(df_customers, df_products, df_accounts, df_transactions, df_branches)
    
    # 3. KPI Calculation
    kpi_results = calculate_kpis(df_unified)
    
    # 4. Write Results
    write_kpis_to_gcs_and_bq(kpi_results)
    
    spark.stop()