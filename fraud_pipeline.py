import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
# FIX 1: Corrected import location for GroupIntoBatches
from apache_beam.transforms import GroupIntoBatches 
import json
import logging
import time
from datetime import datetime
from google.cloud import aiplatform

# --- Configuration (UPDATE THESE VALUES) ---
# Replace with your actual project ID
PROJECT_ID = 'innate-empire-477313-d4' 
REGION = 'us-central1' 

# Pub/Sub Topics
PUBSUB_INPUT_TOPIC = f'projects/{PROJECT_ID}/topics/transaction-events'
PUBSUB_OUTPUT_TOPIC = f'projects/{PROJECT_ID}/topics/fraud-alerts'

# BigQuery Table for Audit & KPI Measurement
BIGQUERY_AUDIT_TABLE = f'{PROJECT_ID}:fraud_audit.processed_transactions'

# ML/Heuristic Config
ML_ENDPOINT_ID = 'projects/YOUR_GCP_PROJECT_ID/locations/us-central1/endpoints/your_deployed_endpoint_id' 
HEURISTIC_THRESHOLD = 100000.0
# CONFIG for Micro-Batching: Group 50 records for one API/process call
BATCH_SIZE = 50 

# --- PTransforms (Core Logic) ---

class ParseAndKey(beam.DoFn):
    """Parses raw PubSub bytes to dict and keys it for batching: (1, transaction_dict)"""
    def process(self, element):
        # element is the raw bytes object from Pub/Sub
        try:
            # 1. Decode bytes to string, then parse JSON to dict
            transaction_dict = json.loads(element.decode('utf-8'))
            
            # 2. Key the transaction using a constant key (1) 
            # This makes all elements groupable for GroupIntoBatches
            yield (1, transaction_dict)
            
        except Exception as e:
            # In production, send this to a Dead Letter Queue
            logging.error(f"Error parsing raw PubSub message: {e}")
            pass

class PredictFraudBatch(beam.DoFn):
    """Handles the scoring logic, receiving a batch of transactions (micro-batching)."""

    def __init__(self, endpoint_id):
        self.endpoint_id = endpoint_id
        self.client = None

    def setup(self):
        # Initialize Vertex AI client for prediction (Called once per worker process)
        try:
            self.client = aiplatform.gapic.PredictionServiceClient(
                client_options={"api_endpoint": f"{REGION}-aiplatform.googleapis.com"}
            )
        except Exception as e:
            logging.error(f"Failed to initialize Vertex AI client: {e}")
            self.client = None # Ensure client is None if setup fails
    
    def teardown(self):
        del self.client

    # FIX 3: MODIFIED - Accepts the key and the list of transactions (the batch)
    def process(self, keyed_batch):
        # Unpack the tuple: key is the dummy '1', batch_elements is the list of transaction dicts
        key, batch_elements = keyed_batch 
        
        # --- 1. Prepare Features and Transactions from the batch ---
        instances = []
        
        # Iterate over the transaction dictionaries in the batch
        for transaction in batch_elements:
            amount = float(transaction.get('Amount', 0))
            customer_id = transaction.get('CustomerID', 'UNKNOWN')
            velocity_last_10min = hash(customer_id) % 5 
            
            # Prepare features for the ML model (list of feature dicts)
            instances.append({
                "transaction_amount": amount,
                "velocity_last_10min": velocity_last_10min,
                # Add all required features here...
            })

        # --- 2. ML Prediction (MOCKING API Call ONCE PER BATCH) ---
        mock_scores = [0.0] * len(batch_elements)
        if self.client and instances:
            # In a real pipeline, you make ONE API call here with the 'instances' list.
            # response = self.client.predict(endpoint=self.endpoint_id, instances=instances)
            # predictions = response.predictions 
            
            # MOCKING ML result with a list of scores for the whole batch
            mock_scores = [
                0.6 if (instances[i]["velocity_last_10min"] > 3 and instances[i]["transaction_amount"] > 5000) else 0.1
                for i in range(len(instances))
            ]

        # --- 3. Process Scores and Yield Results ---
        for i, transaction in enumerate(batch_elements):
            ml_risk_score = mock_scores[i]
            amount = float(transaction.get('Amount', 0))
            
            # Heuristic Check
            is_suspicious_heuristic = amount > HEURISTIC_THRESHOLD
            final_risk_score = max(ml_risk_score, 0.0)
            
            if is_suspicious_heuristic:
                final_risk_score = max(final_risk_score, 0.8) 

            # Prepare Auditing & Alert Record
            transaction['timestamp_processed'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')
            transaction['risk_score'] = final_risk_score
            transaction['is_fraud_alert'] = final_risk_score >= 0.7 
            
            # Ensure TransactionDate is TIMESTAMP format for BigQuery
            try:
                # Assuming TransactionDate is in the format '%Y-%m-%d %H:%M:%S'
                transaction['TransactionDate'] = datetime.strptime(
                    transaction['TransactionDate'], '%Y-%m-%d %H:%M:%S'
                ).strftime('%Y-%m-%d %H:%M:%S')
            except ValueError:
                logging.warning(f"Invalid date format for transaction: {transaction.get('TransactionID')}")
                
            # Yield the single processed record
            yield transaction
            
class FilterAlerts(beam.DoFn):
    """Filters processed records and only yields high-risk alerts."""
    def process(self, element):
        # This will be picked up by the Cloud Function subscriber
        if element.get('is_fraud_alert'):
            # Yield the JSON string for the downstream blocking action
            yield json.dumps({
                'transaction_id': element.get('TransactionID'),
                'account_id': element.get('AccountID'),
                'risk_score': element.get('risk_score'),
                'reasons': 'High Risk Score / Heuristic Breach',
                'action': 'BLOCK_TRANSACTION'
            }).encode('utf-8')


def run(argv=None):
    # DataflowRunner is specified on the command line
    options = PipelineOptions(argv)
    
    with beam.Pipeline(options=options) as p:
        
        # 1. Read from Pub/Sub Input Topic (PCollection of raw bytes)
        transactions = p | 'Read PubSub' >> beam.io.ReadFromPubSub(topic=PUBSUB_INPUT_TOPIC)
        
        # FIX 2: Parse, Decode, and Key the data for GroupIntoBatches
        keyed_transactions = transactions | 'Parse and Key' >> beam.ParDo(ParseAndKey())
        
        # 2. GROUP RECORDS FOR EFFICIENT EXTERNAL CALLS (The FIX for 79-min latency)
        batched_transactions = keyed_transactions | 'Group into Batches' >> GroupIntoBatches(batch_size=BATCH_SIZE)
        
        # 3. Process: Heuristics, ML Prediction, and Auditing (Now operating on batches)
        processed_transactions = batched_transactions | 'Analyze and Score' >> beam.ParDo(PredictFraudBatch(ML_ENDPOINT_ID))
        
        # 4. Write all processed records to BigQuery for auditing (KPI calculation)
        # Note: This PCollection is already unkeyed as PredictFraudBatch yields unkeyed dictionaries.
        processed_transactions | 'Write to BigQuery Audit' >> beam.io.WriteToBigQuery(
            table=BIGQUERY_AUDIT_TABLE,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )
        
        # 5. Filter high-risk alerts
        fraud_alerts = processed_transactions | 'Filter High Risk' >> beam.ParDo(FilterAlerts())
        
        # 6. Write alerts to the output Pub/Sub topic for immediate blocking action
        fraud_alerts | 'Write Fraud Alerts' >> beam.io.WriteToPubSub(topic=PUBSUB_OUTPUT_TOPIC)

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    from datetime import datetime
    run()