from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator 
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator# Fixed Import
from airflow.utils.dates import days_ago
from datetime import datetime

# --- Configuration (MATCHES YOUR ENVIRONMENT) ---
PROJECT_ID = "innate-empire-477313-d4"
# ... (rest of your DAG code remains the same)

# --- Configuration (MATCHES YOUR ENVIRONMENT) ---
PROJECT_ID = "innate-empire-477313-d4"
REGION = "us-central1"
GCS_BUCKET = "fraud-project-data-bucket"
TEMPLATE_GCS_PATH = f"gs://{GCS_BUCKET}/templates/fraud_pipeline_template" # Path to your compiled Dataflow template
DATA_GCS_PATH = "data/transactions/simulated_transactions.csv"
INPUT_TOPIC = f"projects/{PROJECT_ID}/topics/transaction-events"
BIGQUERY_TABLE = f"{PROJECT_ID}:fraud_detection.results" # Assuming this is passed as a parameter

# --- Simulated Publisher Functions ---
# NOTE: These functions must be importable or defined in the DAG file.
# We are using dummy placeholders for the complex CSV-to-GCS logic for brevity.

def generate_and_upload_csv_callable(bucket_name, blob_name, num_records):
    """Placeholder for the generate_data.py logic."""
    print(f"Simulating CSV generation for {num_records} records and uploading to gs://{bucket_name}/{blob_name}")
    # In a real script, this would call your generation logic and upload to GCS.
    return f"gs://{bucket_name}/{blob_name}"

def publish_gcs_to_pubsub_callable(gcs_uri, topic_path):
    """
    Placeholder for the bulk GCS-to-PubSub publishing logic.
    In a real pipeline, this would launch a separate Dataflow batch job (Template) 
    to efficiently read the CSV and publish all rows.
    """
    print(f"Simulating bulk publishing of {gcs_uri} to topic {topic_path}")
    # For a simple DAG, this might be another PythonOperator reading GCS and using the pubsub client.
    return "Publishing completed."

# --- Airflow DAG Definition ---

with DAG(
    dag_id='fraud_detection_orchestrator',
    start_date=days_ago(1),
    # If the streaming job is already running, set this to None or use external checks.
    # We keep it as @daily for demonstration, but you should only run the streaming launch ONCE.
    schedule=None, 
    catchup=False,
    tags=['gcp', 'streaming', 'dataflow'],
) as dag:

    # --- PART 1: Data Generation & Publishing (The Batch Component) ---

    # Task 1: Generate the CSV file and store it in GCS
    # Uses the PythonOperator to run the Python logic defined above/in your imported file.
    generate_data = PythonOperator(
        task_id='generate_and_upload_csv',
        python_callable=generate_and_upload_csv_callable,
        op_kwargs={
            'bucket_name': GCS_BUCKET,
            'blob_name': DATA_GCS_PATH,
            'num_records': 10000 # Example: Generate 10k records
        },
    )

    # Task 2: Publish the CSV content to Pub/Sub
    # We'll simulate this by using another PythonOperator, but ideally, this is a dedicated Dataflow batch job.
    publish_csv_data = PythonOperator(
        task_id='bulk_publish_csv_to_pubsub',
        python_callable=publish_gcs_to_pubsub_callable,
        op_kwargs={
            'gcs_uri': f"gs://{GCS_BUCKET}/{DATA_GCS_PATH}",
            'topic_path': INPUT_TOPIC
        },
    )

    # --- PART 2: Streaming Dataflow Job Management (Continuous Component) ---

    # Task 3: Launch the Streaming Pipeline
    # NOTE: Using DataflowStartJobOperator, which supports Classic and Flex templates.
    # For the recommended Flex Template approach, use DataflowStartFlexTemplateOperator.
    start_streaming_job = DataflowStartFlexTemplateOperator(
        task_id="start_streaming_fraud_pipeline",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "containerSpecGcsPath": TEMPLATE_GCS_PATH,
                "jobName": f"fraud-detector-stream-{'{{ ds_nodash }}'}",
                "parameters": {
                    "input_topic": INPUT_TOPIC,
                    "bigquery_table": BIGQUERY_TABLE,
                    # Add any other required parameters from your Beam file
                },
                # Crucial for streaming: set environment to stream
                "environment": {
                    "tempLocation": f"gs://{GCS_BUCKET}/tmp/",
                    "stagingLocation": f"gs://{GCS_BUCKET}/stage/"
                }
            }
        },
    )

    # --- Set Dependencies ---
    # The batch publishing must run first.
    # The streaming job launch is often manual or runs on the first DAG run.
    generate_data >> publish_csv_data >> start_streaming_job