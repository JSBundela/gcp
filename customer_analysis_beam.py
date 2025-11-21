import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery
from apache_beam.transforms.window import TimestampedValue
from typing import NamedTuple # Used for conceptual schema definition
import logging
import re
from datetime import datetime
import typing

# Set logging level for the pipeline
logging.basicConfig(level=logging.INFO)

# --- Configuration ---
GCS_BUCKET = "gs://your-retail-bank-bucket"
LANDING_ZONE = f"{GCS_BUCKET}/landing_zone"
BIGQUERY_PROJECT = "innate-empire-477313-d4"
BIGQUERY_DATASET = "bank_analytics"
SUSPICIOUS_THRESHOLD = 100000.00

# --- SCHEMA DEFINITION (For conceptual reference/BigQuery schema definitions) ---
class UnifiedTransaction(NamedTuple):
    transaction_id: str
    transaction_date: str
    transaction_amount: float
    customer_id: str
    customer_name: str
    account_number: str 
    branch_id: str
    branch_location: str
    product_id: str
    
# --- Helper DoFns ---

class ParseCSV(beam.DoFn):
    """Parses a CSV line and converts it into a dictionary."""
    def __init__(self, header):
        self.header = header
        
    def process(self, element):
        values = element.split(',')
        if len(values) == len(self.header):
            yield dict(zip(self.header, values))

class CleanseCustomer(beam.DoFn):
    """Cleanses and validates customer data. (Currently relaxed for debugging flow)"""
    def process(self, element):
        # Using generated column names: 'Name', 'CustomerID', 'Email'
        EMAIL_REGEX = r"^\S+@\S+\.\S+$"
        if (element.get('Name') and element.get('CustomerID') and
            re.match(EMAIL_REGEX, str(element.get('Email')))):
            yield element
        # NOTE: If validation fails, this DoFn yields nothing, effectively dropping the record.

class CleanseTransaction(beam.DoFn):
    """Cleanses transaction data and converts date/amount fields."""
    def process(self, element):
        try:
            if not all(element.get(k) for k in ['TransactionDate', 'Amount', 'AccountID']):
                return

            date_time_str = element['TransactionDate'].strip() 
            element['Amount'] = float(element['Amount'])
            
            # Key Fix: Ensure AccountID (the join key) is a string
            element['AccountID'] = str(element['AccountID']).strip()
            
            # Fix: Handle the synthetic data's full timestamp format (%Y-%m-%d %H:%M:%S)
            try:
                transaction_dt = datetime.strptime(date_time_str, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                # Fallback to date-only if the time component is missing/badly formatted
                transaction_dt = datetime.strptime(date_time_str.split(' ')[0], "%Y-%m-%d")
            
            # Use only the clean date part in the output dictionary
            element['TransactionDate'] = transaction_dt.strftime("%Y-%m-%d")

            yield TimestampedValue(element, transaction_dt.timestamp())
        except (ValueError, TypeError) as e:
            logging.warning(f"Skipping bad transaction record ({e}): {element}")

# --- Pipeline Logic Functions ---

def read_and_cleanse_data(pipeline):
    """Reads all CSV files and performs initial cleansing."""
    
    # Headers matching the generated data (case-sensitive)
    CUSTOMER_HEADER = ['CustomerID', 'Name', 'Gender', 'Age', 'Email', 'Phone', 'JoinDate', 'Demographics_City']
    PRODUCT_HEADER = ['ProductID', 'ProductName', 'Category']
    ACCOUNT_HEADER = ['AccountID', 'CustomerID', 'BranchID', 'AccountType', 'Status', 'OpeningBalance']
    BRANCH_HEADER = ['BranchID', 'BranchName', 'Region', 'State']
    TRANSACTION_HEADER = ['TransactionID', 'AccountID', 'ProductID', 'TransactionDate', 'Amount', 'Type', 'is_Suspicious_Flag']
    
    # 1. Customers
    customers_pcoll = (pipeline
        | 'ReadCustomers' >> beam.io.ReadFromText(f"{LANDING_ZONE}/3_Customers.csv", skip_header_lines=1, validate=False)
        | 'ParseCustomers' >> beam.ParDo(ParseCSV(CUSTOMER_HEADER))
        | 'CleanseCustomers' >> beam.ParDo(CleanseCustomer())
        | 'KeyCUST' >> beam.Map(lambda x: (x['CustomerID'], x)) 
    )

    # 2. Transactions
    transactions_pcoll = (pipeline
        | 'ReadTransactions' >> beam.io.ReadFromText(f"{LANDING_ZONE}/5_Transactions.csv", skip_header_lines=1, validate=False)
        | 'ParseTransactions' >> beam.ParDo(ParseCSV(TRANSACTION_HEADER))
        | 'CleanseTransactions' >> beam.ParDo(CleanseTransaction())
        | 'KeyTXN' >> beam.Map(lambda x: (x['AccountID'], x)) # Key is AccountID string
    )
    
    # 3. Products
    products_pcoll = (pipeline 
        | 'ReadProducts' >> beam.io.ReadFromText(f"{LANDING_ZONE}/2_Products.csv", skip_header_lines=1, validate=False)
        | 'ParseProducts' >> beam.ParDo(ParseCSV(PRODUCT_HEADER))
        | 'KeyPROD' >> beam.Map(lambda x: (x['ProductID'], x))
    )

    # 4. Accounts 
    accounts_pcoll = (pipeline 
        | 'ReadAccounts' >> beam.io.ReadFromText(f"{LANDING_ZONE}/4_Accounts.csv", skip_header_lines=1, validate=False)
        | 'ParseAccounts' >> beam.ParDo(ParseCSV(ACCOUNT_HEADER))
        | 'KeyACCT' >> beam.Map(lambda x: (x['AccountID'], x)) # Key is AccountID string
    )

    # 5. Branches
    branches_pcoll = (pipeline 
        | 'ReadBranches' >> beam.io.ReadFromText(f"{LANDING_ZONE}/1_Branches.csv", skip_header_lines=1, validate=False)
        | 'ParseBranches' >> beam.ParDo(ParseCSV(BRANCH_HEADER))
        | 'KeyBRNCH' >> beam.Map(lambda x: (x['BranchID'], x))
    )
    
    # ----------------------------------------------------------------------
    # CRITICAL FIX: Ensure the return order matches the assignment order
    # in run_bank_analysis (customers, products, accounts, transactions, branches)
    # ----------------------------------------------------------------------
    return (customers_pcoll, 
            products_pcoll, 
            accounts_pcoll, 
            transactions_pcoll,  
            branches_pcoll) 

def create_unified_transactions(customers_pcoll, products_pcoll, accounts_pcoll, branches_pcoll, transactions_pcoll):
    """Performs CoGroupByKey joins to create the unified transaction view, returning a standard Dictionary PCollection."""
    
    # Join Transactions (transactions_pcoll) and Accounts (accounts_pcoll) by AccountID
    account_join = ({'txn': transactions_pcoll, 'acct': accounts_pcoll} 
        | 'JoinTxnAccount' >> beam.CoGroupByKey()
    )

    # Flatten CoGroupByKey results and map to the final dictionary schema
    curated_data_pcoll = (account_join
        | 'SimulateFinalJoin' >> beam.FlatMap(lambda element: [
            {
                'transaction_id': txn.get('TransactionID', ''),
                'transaction_date': txn.get('TransactionDate', ''),
                'transaction_amount': txn.get('Amount', 0.0),
                'customer_id': acct.get('CustomerID', 'CUST0'),
                'customer_name': 'Unknown', 
                'account_number': element[0], # The join key (AccountID)
                'branch_id': acct.get('BranchID', ''), 
                'branch_location': 'Unknown',
                'product_id': txn.get('ProductID', '')
            }
            # Corrected iteration over lists of dictionaries
            for txn in element[1]['txn']
            for acct in element[1]['acct']
        ])
    )
    
    logging.info(f"-> Curated data (standard Dictionary PCollection) is ready.")
    
    return curated_data_pcoll 


def calculate_kpis(df_unified_pcoll):
    """Calculates KPIs using the curated Dictionary PCollection and writes to BigQuery."""
    
    # BigQuery Schema definitions (required since we are not using Beam.Row for auto-inference)
    BQC_SCHEMA = {
        'fields': [
            {'name': 'customer_id', 'type': 'STRING'},
            {'name': 'total_volume_in_INR', 'type': 'FLOAT'}
        ]
    }
    BQS_SCHEMA = {
        'fields': [
            {'name': 'transaction_id', 'type': 'STRING'},
            {'name': 'transaction_date', 'type': 'STRING'},
            {'name': 'transaction_amount', 'type': 'FLOAT'},
            {'name': 'customer_id', 'type': 'STRING'},
            {'name': 'customer_name', 'type': 'STRING'},
            {'name': 'account_number', 'type': 'STRING'},
            {'name': 'branch_id', 'type': 'STRING'},
            {'name': 'branch_location', 'type': 'STRING'},
            {'name': 'product_id', 'type': 'STRING'}
        ]
    }

    # 1. KPI 5: Suspicious Transactions 
    kpi_5_pcoll = (df_unified_pcoll
        | 'FilterSuspicious' >> beam.Filter(lambda x: x['transaction_amount'] > SUSPICIOUS_THRESHOLD)
        | 'WriteKPI5' >> WriteToBigQuery(
            table="kpi_suspicious_transactions",
            dataset=BIGQUERY_DATASET,
            project=BIGQUERY_PROJECT,
            schema=BQS_SCHEMA, 
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        )
    )
    
    # 2. KPI 1: Top Customer Volume
    kpi_1_pcoll = (df_unified_pcoll
        | 'KeyCustomerAmount' >> beam.Map(lambda x: (x['customer_id'], x['transaction_amount']))
        | 'CombineVolume' >> beam.CombinePerKey(sum)
        | 'FormatKPI1' >> beam.Map(lambda x: {'customer_id': x[0], 'total_volume_in_INR': x[1]})
        | 'WriteKPI1' >> WriteToBigQuery(
            table="kpi_top_customer_volume",
            dataset=BIGQUERY_DATASET,
            project=BIGQUERY_PROJECT,
            schema=BQC_SCHEMA, 
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        )
    )


# --- Main Pipeline Execution ---

def run_bank_analysis(pipeline_options):
    """Main function to define and run the Beam pipeline."""
    with beam.Pipeline(options=pipeline_options) as pipeline:
        
        # NOTE: Variable assignment order must match return order in read_and_cleanse_data
        customers, products, accounts, transactions, branches = read_and_cleanse_data(pipeline)

        df_unified_pcoll = create_unified_transactions(
            customers, products, accounts, branches, transactions
        )
        
        calculate_kpis(df_unified_pcoll)

# --- Execution Command ---
if __name__ == '__main__':
    options = PipelineOptions()
    google_cloud_options = options.view_as(GoogleCloudOptions)
    
    google_cloud_options.project = BIGQUERY_PROJECT
    google_cloud_options.region = 'us-central1'
    
    google_cloud_options.temp_location = f'{GCS_BUCKET}/dataflow_temp'
    google_cloud_options.staging_location = f'{GCS_BUCKET}/dataflow_staging'
    
    options.view_as(beam.options.pipeline_options.StandardOptions).runner = 'DataflowRunner'

    logging.info("Submitting Dataflow job...")
    run_bank_analysis(options)