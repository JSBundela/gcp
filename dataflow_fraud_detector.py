import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import json
import time
import random

# --- GCP/Service Configuration ---
PROJECT_ID = "innate-empire-477313-d4"
INPUT_TOPIC = f"projects/{PROJECT_ID}/topics/transaction-events"
OUTPUT_TOPIC = f"projects/{PROJECT_ID}/topics/fraud-alerts"
BIGQUERY_TABLE = f"{PROJECT_ID}:fraud_detections.results" # Destination for audit logging
GCS_TEMP_LOCATION = "gs://fraud-project-data-bucket/tmp" # UPDATED: Using your existing bucket

# REQUIRED: BigQuery Schema Definition (Matches the 'alert' dictionary structure)
BIGQUERY_SCHEMA = {
    'fields': [
        {'name': 'transaction_id', 'type': 'STRING', 'mode': 'REQUIRED'},
        {'name': 'account_id', 'type': 'STRING', 'mode': 'REQUIRED'},
        {'name': 'amount', 'type': 'FLOAT', 'mode': 'REQUIRED'},
        {'name': 'status', 'type': 'STRING', 'mode': 'REQUIRED'},
        {'name': 'reason', 'type': 'STRING', 'mode': 'REQUIRED'},
        {'name': 'fraud_score', 'type': 'FLOAT', 'mode': 'REQUIRED'},
        {'name': 'ttd_ms', 'type': 'INTEGER', 'mode': 'REQUIRED'},
        {'name': 'processed_timestamp', 'type': 'INTEGER', 'mode': 'REQUIRED'},
        {'name': 'is_true_fraud', 'type': 'BOOLEAN', 'mode': 'REQUIRED'}
    ]
}

# --- Simulated External Service Calls (Real-World: Vertex AI & Memorystore) ---

class RealTimeFeatureStore(object):
    """Simulates accessing Memorystore (Redis) for real-time feature lookup."""
    def get_features(self, account_id):
        # Simulated velocity features from the last 5 minutes (stateful info)
        velocity_5min = random.randint(1, 10) 
        
        # Simulated behavioral profile feature
        avg_tx_amount = random.uniform(50.0, 500.0) 

        return {
            "velocity_5min": velocity_5min,
            "avg_tx_amount": avg_tx_amount
        }

class MLInferenceModel(object):
    """Simulates calling a low-latency Vertex AI Endpoint for ML scoring."""
    def predict(self, features):
        # NOTE: In reality, this would be a high-performance REST call to Vertex AI.
        
        # Simulated prediction logic based on features
        score = 0.0
        if features['transaction']['amount'] > 5000:
            score += 0.4
        if features['realtime']['velocity_5min'] > 5:
            score += 0.3
        
        # Add random noise for realistic variability
        score += random.uniform(-0.1, 0.2) 
        score = max(0.0, min(1.0, score)) # Keep score between 0 and 1
        
        # Simulate the small latency (TTD contribution) of the inference call
        time.sleep(random.uniform(0.005, 0.03)) # 5ms to 30ms latency
        
        return score

# Instantiate simulated external services
FEATURE_STORE = RealTimeFeatureStore()
ML_MODEL = MLInferenceModel()

# --- Apache Beam Pipeline Steps ---

def process_transaction(element):
    """
    Core transformation step: enrichment, inference, and decision.
    """
    try:
        # Check if element is bytes (from Pub/Sub) or already processed (internal)
        if isinstance(element, bytes):
            transaction = json.loads(element.decode('utf-8'))
        else:
            transaction = element
            
        # 1. Feature Enrichment (Call Memorystore)
        realtime_features = FEATURE_STORE.get_features(transaction['account_id'])
        
        # 2. ML Inference (Call Vertex AI)
        all_features = {'transaction': transaction, 'realtime': realtime_features}
        fraud_score = ML_MODEL.predict(all_features)
        
        # 3. Decision Logic (Heuristics + ML Score)
        decision_time = int(time.time() * 1000)
        
        if fraud_score >= 0.75:
            status = 'BLOCKED'
            reason = 'High ML Score'
        elif fraud_score >= 0.5 and transaction['amount'] > 10000:
            status = 'BLOCKED'
            reason = 'ML Score + High Value Heuristic'
        elif fraud_score >= 0.5:
            status = 'REVIEW'
            reason = 'Medium ML Score'
        else:
            status = 'APPROVED'
            reason = 'Low Risk'

        # Calculate Time to Detection (TTD)
        # Note: If running on Dataflow, 'timestamp' comes from the publisher,
        # 'decision_time' is when the pipeline processes it.
        ttd = decision_time - transaction['timestamp']
        
        # Prepare the final alert structure
        alert = {
            "transaction_id": transaction['transaction_id'],
            "account_id": transaction['account_id'],
            "amount": transaction['amount'],
            "status": status,
            "reason": reason,
            "fraud_score": round(fraud_score, 4),
            "ttd_ms": ttd,
            "processed_timestamp": decision_time,
            "is_true_fraud": transaction.get('is_true_fraud', False) # For KPI tracking
        }
        
        yield alert
        
    except Exception as e:
        print(f"Error processing element: {e}")
        # Optionally, push failed messages to a Dead Letter Queue (DLQ)
        
def run():
    """Builds and runs the streaming Dataflow pipeline."""
    options = PipelineOptions(
        streaming=True,
        project=PROJECT_ID,
        region="us-central1", # Change to your preferred region
        runner="DataflowRunner", # Use DataflowRunner for cloud deployment
        temp_location=GCS_TEMP_LOCATION, # MANDATORY for DataflowRunner
        job_name="fraud-detection-stream-job",
        save_main_session=True # Ensures custom classes (like FeatureStore) are available
    )

    with beam.Pipeline(options=options) as p:
        # 1. Read from Pub/Sub
        transactions = (
            p | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC)
        )

        # 2. Process and Decide
        alerts = (
            transactions | "ProcessAndDecide" >> beam.ParDo(process_transaction)
        )
        
        # 3. Write Decision to BigQuery (Audit Log / KPI Source)
        alerts | "WriteToBigQuery" >> beam.io.WriteToBigQuery(
            table=BIGQUERY_TABLE,
            schema=BIGQUERY_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        ) 

        # 4. Serialize Alerts to JSON Bytes (Prepares for Pub/Sub)
        serialized_alerts = (
            alerts 
            | "SerializeAlerts" >> beam.Map(lambda alert: json.dumps(alert).encode('utf-8'))
        )
        
        # 5. Publish Alert to Pub/Sub (Trigger Downstream Actions)
        serialized_alerts | "PublishToAlertsTopic" >> beam.io.WriteToPubSub(
            topic=OUTPUT_TOPIC,
            with_attributes=False,
        )

if __name__ == '__main__':
    print("Starting Cloud Dataflow deployment script...")
    run()