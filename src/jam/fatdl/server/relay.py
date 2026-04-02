import json
import time
import psycopg2
from confluent_kafka import Producer

# --- Config ---
DB_PARAMS = "dbname=postgres user=fatdl password=fatdl_pass host=fatdl-db port=5433"
KAFKA_CONFIG = {
    'bootstrap.servers': 'fatdl-kafka:9092',
    'linger.ms': 0,           # Send immediately for low latency
    'acks': 'all'             # Ensure persistence
}

def delivery_report(err, msg, conn, outbox_id):
    """Callback triggered once Kafka confirms the message is stored."""
    if err is not None:
        print(f"[ERROR] Message delivery failed: {err}")
    else:
        # SUCCESS: Now we can safely remove it from the outbox
        with conn.cursor() as cur:
            cur.execute("DELETE FROM tbl_outbox WHERE id = %s", (outbox_id,))
            conn.commit()
            print(f"[RELAY] Successfully sent and cleared outbox ID: {outbox_id}")

def run_relay():
    p = Producer(KAFKA_CONFIG)
    conn = psycopg2.connect(DB_PARAMS)
    
    print("[*] Outbox Relay started. Monitoring 'outbox' table...")

    try:
        while True:
            with conn.cursor() as cur:
                # 1. Fetch the oldest pending messages
                cur.execute("SELECT id, topic, message_key, payload FROM fatdl.tbl_outbox ORDER BY id ASC LIMIT 10")
                rows = cur.fetchall()

                for row in rows:
                    oid, topic, m_key, payload = row
                    
                    # 2. Produce to Kafka
                    # We pass 'oid' to the callback so we know which one to delete later
                    p.produce(
                        topic, 
                        key=m_key, 
                        value=json.dumps(payload).encode('utf-8'),
                        callback=lambda err, msg, o=oid: delivery_report(err, msg, conn, o)
                    )
            
            # 3. Trigger delivery reports and clear the producer queue
            p.poll(0.1) 
            
            # Small sleep to prevent high CPU during idle periods
            time.sleep(0.1) 
            
    except KeyboardInterrupt:
        pass
    finally:
        conn.close()

if __name__ == "__main__":
    run_relay()