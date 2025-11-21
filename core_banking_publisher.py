import json
import time
import random
from google.cloud import pubsub_v1

# --- GCP Configuration ---
PROJECT_ID = "innate-empire-477313-d4"
TOPIC_ID = "transaction-events"
PUBLISHER_CLIENT = pubsub_v1.PublisherClient()
TOPIC_PATH = PUBLISHER_CLIENT.topic_path(PROJECT_ID, TOPIC_ID)

# --- Simulated Data Generation ---
ACCOUNT_IDS = [f"CUST{i:04d}" for i in range(1001, 1020)]
FRAUD_PROBABILITY = 0.03  # 3% of transactions are simulated fraud

def generate_transaction():
    """Generates a single, simulated transaction event."""
    account_id = random.choice(ACCOUNT_IDS)
    is_fraud = random.random() < FRAUD_PROBABILITY
    
    # Fraudulent transactions tend to be higher value and potentially from new accounts
    if is_fraud:
        amount = round(random.uniform(5000.00, 25000.00), 2)
        transaction_type = "Authorized_Push_Payment"
    else:
        amount = round(random.uniform(10.00, 1500.00), 2)
        transaction_type = random.choice(["Online_Purchase", "ATM_Withdrawal", "P2P_Transfer"])

    event = {
        "transaction_id": str(random.randint(10000000, 99999999)),
        "account_id": account_id,
        "amount": amount,
        "timestamp": int(time.time() * 1000), # Milliseconds since epoch
        "location": random.choice(["US", "CA", "MX"]),
        # 'is_true_fraud' is for model training/labeling in a real system, but here we use it for simulation tracking
        "is_true_fraud": is_fraud 
    }
    return event

def publish_transaction_event(event):
    """Encodes the event and publishes it to the Pub/Sub topic."""
    data = json.dumps(event).encode("utf-8")
    
    # The publish call is asynchronous
    future = PUBLISHER_CLIENT.publish(TOPIC_PATH, data)
    
    # We block momentarily to get the message ID and ensure delivery for the demo
    # In a high-throughput service, futures are usually handled in batches/callbacks.
    try:
        message_id = future.result(timeout=5)
        print(f"[{'FRAUD' if event['is_true_fraud'] else 'LEGIT'}] Published {event['transaction_id']} (Amount: ${event['amount']:.2f}) with ID: {message_id}")
    except Exception as e:
        print(f"Failed to publish transaction {event['transaction_id']}: {e}")

def main():
    """Main loop to simulate real-time transaction generation."""
    print(f"Starting real-time transaction publisher to topic: {TOPIC_ID}")
    
    # NOTE: Ensure the Pub/Sub topic 'transaction-events' exists in your GCP project.
    
    try:
        while True:
            transaction = generate_transaction()
            publish_transaction_event(transaction)
            
            # Simulate real-time stream velocity (1-5 transactions per second)
            time.sleep(random.uniform(0.2, 1.0)) 
    except KeyboardInterrupt:
        print("\nPublisher stopped by user.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    main()