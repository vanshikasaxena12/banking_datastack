# consumer/kafka_to_minio.py
import os
import json
import time
import boto3
import pandas as pd
from datetime import datetime, timezone
from kafka import KafkaConsumer, TopicPartition
from dotenv import load_dotenv

# -----------------------------
# Load environment variables
# -----------------------------
load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_GROUP = os.getenv("KAFKA_GROUP", "minio-landing-group")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "raw")

TOPICS = [
    "banking_server.public.customers",
    "banking_server.public.accounts",
    "banking_server.public.transactions",
]

# -----------------------------
# MinIO client
# -----------------------------
s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
)

# Ensure bucket exists
buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
if MINIO_BUCKET not in buckets:
    s3.create_bucket(Bucket=MINIO_BUCKET)
    print(f"🪣 Bucket created: {MINIO_BUCKET}")
else:
    print(f"🪣 Using bucket: {MINIO_BUCKET}")

# -----------------------------
# Kafka Consumer
# -----------------------------
def make_consumer():
    return KafkaConsumer(
        *TOPICS,
        bootstrap_servers=[s.strip() for s in KAFKA_BOOTSTRAP.split(",")],
        security_protocol="PLAINTEXT",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=KAFKA_GROUP,
        api_version=(2, 8, 0),
        value_deserializer=lambda x: json.loads(x.decode("utf-8")) if x else None,
        consumer_timeout_ms=1000,
    )

consumer = make_consumer()
print("✅ Kafka consumer connected — listening for CDC events...\n")

# -----------------------------
# Write to MinIO
# -----------------------------
def write_to_minio(table_name, records):
    if not records:
        return

    df = pd.DataFrame(records)

    now = datetime.now(timezone.utc)
    date_str = now.strftime("%Y-%m-%d")
    filename = f"{table_name}_{now.strftime('%H%M%S%f')}.parquet"

    df.to_parquet(filename, engine="fastparquet", index=False)

    s3_key = f"{table_name}/date={date_str}/{filename}"
    s3.upload_file(filename, MINIO_BUCKET, s3_key)
    os.remove(filename)

    print(f"📤 Uploaded {len(records)} rows → s3://{MINIO_BUCKET}/{s3_key}")

# -----------------------------
# Buffers & Offsets
# -----------------------------
batch_size = int(os.getenv("BATCH_SIZE", "10"))
buffers = {t: [] for t in TOPICS}

# offsets_to_commit = { TopicPartition → offset }
offsets_to_commit = {}

# -----------------------------
# Main
# -----------------------------
try:
    while True:
        message_found = False

        for msg in consumer:
            message_found = True
            print("RAW EVENT:", msg.value)

            payload = (msg.value or {}).get("payload")
            if not payload:
                print("⚠️ Empty payload — skipping")
                continue

            op = payload.get("op")
            record = payload.get("after") if op in ("c", "u", "r") else payload.get("before")

            if not record:
                print("⚠️ No useful record — skipping")
                continue

            # Append to buffer
            buffers[msg.topic].append(record)

            tp = TopicPartition(msg.topic, msg.partition)
            offsets_to_commit[tp] = msg.offset + 1

            print(f"➡️ [{msg.topic}] OP={op}, buffer={len(buffers[msg.topic])}")

            # batch full
            if len(buffers[msg.topic]) >= batch_size:
                table = msg.topic.split(".")[-1]

                try:
                    write_to_minio(table, buffers[msg.topic])

                    # Commit only the topic/partition offsets relevant to this table
                    commit_map = {
                        tp2: off for tp2, off in offsets_to_commit.items() if tp2.topic == msg.topic
                    }

                    if commit_map:
                        consumer.commit(offsets=commit_map)
                        print(f"✅ Offsets committed: {commit_map}")

                    buffers[msg.topic] = []

                except Exception as e:
                    print(f"❌ Commit/Write Error: {e}")
                finally:
                    # Clear committed offsets
                    offsets_to_commit = {
                        tp2: off for tp2, off in offsets_to_commit.items() if tp2.topic != msg.topic
                    }

        if not message_found:
            time.sleep(1)

except KeyboardInterrupt:
    print("\nInterrupted by user. Shutting down...")

finally:
    consumer.close()
    print("🚪 Consumer closed.")
