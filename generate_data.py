import csv
import time
import random

# --- Simulated Data Generation Configuration ---
OUTPUT_FILE = "transactions.csv"
NUM_TRANSACTIONS = 5000  # Number of simulated transactions to generate
ACCOUNT_IDS = [f"CUST{i:04d}" for i in range(1001, 1020)]
FRAUD_PROBABILITY = 0.03

def generate_transaction():
    """Generates a single, simulated transaction event."""
    account_id = random.choice(ACCOUNT_IDS)
    is_fraud = random.random() < FRAUD_PROBABILITY
    
    # Fraudulent transactions tend to be higher value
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
        "is_true_fraud": is_fraud 
    }
    return event

def main():
    """Generates transactions and writes them to a CSV file."""
    print(f"Generating {NUM_TRANSACTIONS} transactions...")
    
    # Define the fields (header) for the CSV file
    fieldnames = ["transaction_id", "account_id", "amount", "timestamp", "location", "is_true_fraud"]

    with open(OUTPUT_FILE, 'w', newline='') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        
        # Write the header row
        writer.writeheader()
        
        # Write the transaction data
        for i in range(NUM_TRANSACTIONS):
            transaction = generate_transaction()
            writer.writerow(transaction)
            if (i + 1) % 500 == 0:
                print(f"  ... {i + 1} records written.")

    print(f"\n✅ Data generation complete. Saved to: **{OUTPUT_FILE}**")

if __name__ == "__main__":
    main()