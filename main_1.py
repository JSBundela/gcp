import json

def block_transaction_mock(request):
    """Mocks the Core Banking system's API for blocking a transaction."""
    try:
        request_json = request.get_json(silent=True)
        
        if request_json and 'transaction_id' in request_json:
            transaction_id = request_json['transaction_id']
            account_id = request_json.get('account_id', 'N/A')
            
            # --- Successful Block Simulation ---
            print(f"Mock Block Success: Received request to block Transaction ID: {transaction_id} for Account: {account_id}")
            
            # Return a success message (HTTP 200)
            return json.dumps({
                "status": "success", 
                "message": "Transaction successfully placed on hold/blocked."
            }), 200, {'ContentType':'application/json'}

        return "Missing transaction_id in request.", 400
    except Exception as e:
        print(f"Error in mock block API: {e}")
        return "Internal server error.", 500