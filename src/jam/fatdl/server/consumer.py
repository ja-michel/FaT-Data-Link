import json
import psycopg2
from psycopg2.extras import Json
from confluent_kafka import Consumer, KafkaError

# --- Config ---
DB_PARAMS = "dbname=postgres user=fatdl password=fatdl_pass host=fatdl-db port=5433"
KAFKA_CONFIG = {
    'bootstrap.servers': 'fatdl-kafka:9092',
    'group.id': 'entity-processor-v1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,  # We only commit offset AFTER DB success
    # 'debug': 'broker,cgrp,topic',
}
REQUEST_TOPIC = 'entity-updates-req'
RESPONSE_TOPIC = 'entity-updates-res'

def process_message(conn, msg_data):
    header = msg_data['header']
    payload = msg_data['payload']
    
    eid = header['entityId']
    base_version = header['baseVersion']
    corr_id = header['correlationId']

    with conn.cursor() as cur:
        # 1. Fetch current state to decide: Update, Idempotent Replay, or Conflict
        cur.execute(
            "SELECT version, last_correlation_id, payload FROM fatdl.tbl_entities WHERE entity_id = %s FOR UPDATE",
            (eid,)
        )
        row = cur.fetchone()

        
        if not row: # --- CASE 1: NEW ENTITY ---
            print(f"[INFO] No existing record for {eid}. Treating as new entity creation with baseVersion {base_version}")
            if base_version == 0:
                # Green Path: Create the record
                status = "SUCCESS"
                final_version = 1
                final_payload = payload
                
                cur.execute("""
                    INSERT INTO tbl_entities (entity_id, version, payload, last_correlation_id)
                    VALUES (%s, %s, %s, %s)
                """, (eid, final_version, Json(final_payload), corr_id))
                
                # Audit the 'Creation' (old_payload is None)
                cur.execute("""
                    INSERT INTO tbl_entity_audit_log (entity_id, old_version, new_version, old_payload, new_payload, correlation_id)
                    VALUES (%s, 0, 1, NULL, %s, %s)
                """, (eid, Json(final_payload), corr_id))
            else:
                # Error: UI tried to update a record that doesn't exist (maybe deleted?)
                status = "ERROR_NOT_FOUND"
                final_version = 0
                final_payload = None
        
        else: # --- CASE 2: EXISTING ENTITY ---
            current_version, last_corr_id, current_payload = row

            # SCENARIO A: Idempotency (Already processed this exact message)
            if last_corr_id == corr_id:
                status = "SUCCESS"
                final_version = current_version
                final_payload = current_payload
                print(f"[IDEMPOTENT] Skipping update for {eid}, already processed {corr_id}")

            # SCENARIO B: Conflict (UI had version 5, DB is already at 6)
            elif current_version != base_version:
                status = "CONFLICT"
                final_version = current_version
                final_payload = current_payload
                print(f"[CONFLICT] Rejecting update for {eid}. UI: {base_version}, DB: {current_version}")

            # SCENARIO C: Green Path (Success)
            else:
                status = "SUCCESS"
                final_version = current_version + 1
                final_payload = payload
                
                # Perform the Update
                cur.execute("""
                    UPDATE tbl_entities
                    SET version = %s, overrides = %s, last_correlation_id = %s, updated_at = NOW()
                    WHERE entity_id = %s
                """, (final_version, Json(final_payload), corr_id, eid))
                
                # apply overrides to the entity 
                # read entity and write to outbox

                # Write to Audit Log
                cur.execute("""
                    INSERT INTO tbl_entity_audit_log (entity_id, old_version, new_version, old_payload, new_payload, correlation_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (eid, current_version, final_version, Json(current_payload), Json(final_payload), corr_id))

        # 2. Write to Outbox (The Response Message)
        # This happens regardless of SUCCESS or CONFLICT so the UI gets notified
        response_msg = {
            "header": {
                "correlationId": corr_id,
                "status": status,
                "currentVersion": final_version
            },
            "payload": final_payload
        }
        
        cur.execute("""
            INSERT INTO tbl_outbox (topic, message_key, payload)
            VALUES (%s, %s, %s)
        """, ('entity-updates-res', eid, Json(response_msg)))

    # The 'with' block ends, but we commit the whole transaction here
    conn.commit()

def run_consumer():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe([REQUEST_TOPIC])
    print(f"[INFO] Subscribed to topic {REQUEST_TOPIC}")
    # Establish single DB connection for the worker
    conn = psycopg2.connect(DB_PARAMS)
    print("[INFO] Connection to the database established successfully.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue 
            if msg.error():
                print("[ERROR] Error while consuming message: {}".format(msg.error())) 
                continue
            msg_value = msg.value()
            if not msg_value or msg_value == b'':
                print("[WARNING] Received empty message")
                continue

            try:
                print(f"[INFO] Processing message with offset {msg.offset()}")
                msg_data = json.loads(msg_value.decode('utf-8'))
                process_message(conn, msg_data)
                
                # Only commit Kafka offset if DB transaction succeeded
                consumer.commit(asynchronous=False)
                
            except Exception as e:
                print(f"Error processing: {e}")
                conn.rollback() # Ensure DB state is clean
    finally:
        consumer.close()
        conn.close()

if __name__ == "__main__":
    run_consumer()