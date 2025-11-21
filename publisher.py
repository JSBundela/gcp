import pandas as pd
from google.cloud import pubsub_v1
import time
import json
import concurrent.futures # Necessary for managing asynchronous publishing

# --- Configuration ---
PROJECT_ID = "innate-empire-477313-d4" # Use your actual project ID
TOPIC_ID = "transaction-events"
CSV_PATH = "5_Transactions.csv" 

# --- Setup ---
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

# --- Read Data ---
try:
    df = pd.read_csv(CSV_PATH)
except FileNotFoundError:
    print(f"ERROR: CSV file not found at {CSV_PATH}")
    exit(1)

# List to hold the Future objects for each publish operation
futures = []
total_rows = len(df)

print(f"Starting to publish {total_rows} transactions to {TOPIC_ID}...")

# --- Publishing Loop ---
for index, row in df.iterrows():
    # Convert row to JSON string and encode to bytes
    try:
        # We ensure the row is a dict before conversion if necessary, 
        # but row.to_json() typically works fine here.
        data = row.to_json().encode("utf-8")
        
        # Publish the message and store the future object
        future = publisher.publish(topic_path, data)
        futures.append(future)
    except Exception as e:
        print(f"ERROR preparing or publishing row {index}: {e}")
        continue
    
    # Simulate real-time delay (50 milliseconds per transaction)
    # This dictates the rate of your stream
    time.sleep(0.05) 

# --- Confirmation and Error Checking ---
print("All messages sent to the buffer. Waiting for Pub/Sub acknowledgments...")

# Wait for all the futures to complete and check for errors
successful_count = 0
error_count = 0
for future in concurrent.futures.as_completed(futures):
    try:
        # Calling result() blocks until the message is published and returns the message ID
        future.result()
        successful_count += 1
    except Exception as e:
        error_count += 1
        print(f"ERROR: Failed to publish message: {e}")

print("--- Publishing Summary ---")
print(f"Total rows processed: {total_rows}")
print(f"Successfully published: {successful_count}")
print(f"Failed to publish: {error_count}")
print("Publishing process complete.")