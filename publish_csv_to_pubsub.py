import csv
import json
from google.cloud import pubsub_v1

# --- GCP Configuration ---
PROJECT_ID = "innate-empire-477313-d4"
TOPIC_ID = "transaction-events"
INPUT_FILE = "transactions.csv"
PUBLISHER_CLIENT = pubsub_v1.PublisherClient()
TOPIC_PATH = PUBLISHER_CLIENT.topic_path(PROJECT_ID, TOPIC_ID)

def publish_csv_row(row):
    """Converts a CSV row (dict) to JSON and publishes it to Pub/Sub."""
    
    # Ensure numerical fields are correctly typed if needed (CSV reads everything as string)
    row['amount'] = float(row['amount'])
    row['timestamp'] = int(row['timestamp'])
    # Convert 'is_true_fraud' back to a boolean/proper type if the downstream system expects it
    row['is_true_fraud'] = row['is_true_fraud'].lower() == 'true' 

    # Convert the Python dictionary to a JSON string and encode it for Pub/Sub
    data = json.dumps(row).encode("utf-8")
    
    # The publish call is asynchronous
    future = PUBLISHER_CLIENT.publish(TOPIC_PATH, data)
    
    # Block momentarily to get the message ID for confirmation
    try:
        message_id = future.result(timeout=5)
        is_fraud_status = 'FRAUD' if row['is_true_fraud'] else 'LEGIT'
        print(f"[{is_fraud_status}] Published {row['transaction_id']} (Amount: ${row['amount']:.2f}) with ID: {message_id}")
        return True
    except Exception as e:
        print(f"Failed to publish transaction {row['transaction_id']}: {e}")
        return False

def main():
    """Reads the CSV file row by row and publishes each transaction."""
    
    try:
        print(f"Reading data from **{INPUT_FILE}** and publishing to topic: **{TOPIC_ID}**")
        
        with open(INPUT_FILE, mode='r', newline='') as csvfile:
            # Use DictReader to treat each row as a dictionary with header keys
            reader = csv.DictReader(csvfile)
            
            published_count = 0
            for row in reader:
                if publish_csv_row(row):
                    published_count += 1
                
                # Optional: Add a small delay if you want to simulate a slower stream velocity
                # time.sleep(0.1) 
                
        print(f"\n✅ Finished publishing. **{published_count}** transactions sent to Pub/Sub.")

    except FileNotFoundError:
        print(f"Error: The input file **{INPUT_FILE}** was not found. Please run the generation script first.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    main()