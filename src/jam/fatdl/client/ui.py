import json
import uuid
import threading
from confluent_kafka import Producer, Consumer

# --- Configuration ---
KAFKA_CONFIG = {'bootstrap.servers': 'fatdl-kafka:9092'}
REQUEST_TOPIC = 'entity-updates-req'
RESPONSE_TOPIC = 'entity-updates-res'
ENTITY_ID = 'MVP-ENTITY-001'

# Local state to simulate the UI's view
ui_state = {
    "version": 0,
    "data": {"name": "Initial Name", "status": "DRAFT"}
}

def delivery_report(err, msg):
    if err: print(f"Message delivery failed: {err}")
    print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

# --- 1. Background Listener (Kafka -> UI) ---
def start_listener():
    global ui_state
    c = Consumer({
        **KAFKA_CONFIG,
        'group.id': 'ui-sim-group',
        'auto.offset.reset': 'earliest'
    })
    c.subscribe([RESPONSE_TOPIC])

    print(f"[*] UI Simulator Listening on {RESPONSE_TOPIC}...")
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None: continue
            if msg.error(): continue
            msg_value = msg.value()
            if not msg_value or msg_value == b'':
                print("[WARNING] Received empty message")
                continue

            response = json.loads(msg_value.decode('utf-8'))
            header = response['header']
            payload = response['payload']

            print(f"\n\n[RECEIVE] Status: {header['status']} | New Version: {header['currentVersion']}")
            
            if header['status'] == "SUCCESS" or header['status'] == "CONFLICT":
                # Sync local UI state with the "Source of Truth" from the system
                ui_state["version"] = header['currentVersion']
                ui_state["data"] = payload
                print(f"[SYNC] Local UI updated to Version {ui_state['version']}")
            
            print("Enter new name for entity (or 'q' to quit): ", end='', flush=True)
    finally:
        c.close()

# --- 2. Interactive Producer (UI -> Kafka) ---
def start_ui_loop():
    p = Producer(KAFKA_CONFIG)
    
    while True:
        new_name = input("Enter new name for entity (or 'q' to quit): ")
        if new_name.lower() == 'q': break

        # Update local data (Cumulative)
        ui_state["data"]["name"] = new_name
        
        message = {
            "header": {
                "correlationId": str(uuid.uuid4()),
                "entityId": ENTITY_ID,
                "baseVersion": ui_state["version"]
            },
            "payload": ui_state["data"]
        }

        p.produce(REQUEST_TOPIC, json.dumps(message).encode('utf-8'), callback=delivery_report)
        p.flush()
        print(f"[SENT] Update sent with baseVersion: {ui_state['version']}")

if __name__ == "__main__":
    # Run listener in a separate thread so it doesn't block user input
    listener_thread = threading.Thread(target=start_listener, daemon=True)
    listener_thread.start()
    
    start_ui_loop()