import base64
import json
import requests # Used for simulated API call

# --- Configuration ---
# NOTE: This URL is the actual HTTPS trigger URL for the mock blocking function.
# This URL is called by the function to execute the final blocking action (minimizing FLS).
CORE_BANKING_BLOCK_API = "https://us-central1-innate-empire-477313-d4.cloudfunctions.net/block_transaction_mock" 
# This remains a placeholder for a real notification service (e.g., Firebase, Twilio)
NOTIFICATION_SERVICE_API = "https://notification-service-mock.example.com/send-push" 

def simulate_block_api(transaction_id, account_id):
    """
    Calls the deployed Mock Blocking API to place a hold or block the transaction.
    This action is critical for minimizing FLS.
    """
    try:
        response = requests.post(
            CORE_BANKING_BLOCK_API,
            json={'transaction_id': transaction_id, 'account_id': account_id},
            timeout=3
        )
        if response.status_code == 200:
            print(f"SUCCESS: Transaction {transaction_id} was **BLOCKED** via Core Banking API.")
        else:
            # Check the response text from the mock function for better debugging
            print(f"FAILURE: Core Banking API returned status {response.status_code} for blocking {transaction_id}. Response: {response.text}")
        return response.status_code == 200
    except requests.exceptions.RequestException as e:
        print(f"ERROR: API call failed for blocking {transaction_id}: {e}")
        return False

def simulate_customer_notification(account_id, status, amount):
    """
    Simulates sending a real-time mobile push notification to the customer.
    """
    try:
        message = (
            f"ALERT: Your transaction of ${amount:.2f} was successfully blocked due to suspicious activity." 
            if status == 'BLOCKED' else 
            f"SECURITY: We're reviewing a recent transaction of ${amount:.2f}. Please confirm via your mobile app."
        )
        
        # This remains a mock, as a real notification service setup is complex.
        requests.post(
            NOTIFICATION_SERVICE_API,
            json={'account_id': account_id, 'message': message},
            timeout=1
        )
        print(f"SUCCESS: Notification attempt sent to {account_id} for status: {status}")
    except requests.exceptions.RequestException as e:
        print(f"ERROR: Notification failed for {account_id}: {e}")

def downstream_alert_handler(event, context):
    """
    The entry point for the Cloud Function. Triggered by a Pub/Sub message.
    
    NOTE: This uses the standard (event, context) signature for event-driven functions.
    """
    if 'data' not in event:
        print("No data field found in Pub/Sub message.")
        return # Success (ACK)

    try:
        # Decode the base64 payload from Dataflow (stored in the 'data' field)
        pubsub_message_data = event['data']
        pubsub_message = base64.b64decode(pubsub_message_data).decode('utf-8')
        alert = json.loads(pubsub_message)
        
        # Log basic alert details
        print(f"Received Alert ID: {alert['transaction_id']} | Status: {alert['status']} | TTD: {alert['ttd_ms']}ms")
        
        # Check if the decision requires immediate action
        if alert['status'] == 'BLOCKED':
            # 1. Blocking Action (Minimize FLS)
            simulate_block_api(alert['transaction_id'], alert['account_id'])
            
            # 2. Customer Notification (Enhance Trust)
            simulate_customer_notification(alert['account_id'], alert['status'], alert['amount'])

        elif alert['status'] == 'REVIEW':
            # 1. Human Analyst Alert (e.g., send to a ticketing system)
            print(f"REVIEW Required: Pushing alert {alert['transaction_id']} to human review queue.")
            
            # 2. Customer Notification (Confirmation)
            simulate_customer_notification(alert['account_id'], alert['status'], alert['amount'])
            
        else:
            # APPROVED: No action required
            print(f"Transaction {alert['transaction_id']} approved. No downstream action.")

    except Exception as e:
        print(f"An error occurred during alert processing: {e}")
        # Allows Cloud Functions to acknowledge the message
        return
