
import json
import logging
import uuid
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError
import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "raw-solar-data"
KAFKA_GROUP_ID = "bronze-consumer-group"

MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET = "bronze"

PG_HOST = "localhost"
PG_PORT = 5433
PG_DATABASE = "de_solar"
PG_USER = "postgres"
PG_PASSWORD = "postgres"
BRONZE_TABLE = "bronze_raw"


def create_minio_client():
    logger.info("Connecting to MinIO...")
    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1"
    )
    try:
        s3_client.head_bucket(Bucket=MINIO_BUCKET)
        logger.info(f"Bucket '{MINIO_BUCKET}' already exists")
    except ClientError:
        s3_client.create_bucket(Bucket=MINIO_BUCKET)
        logger.info(f"Bucket '{MINIO_BUCKET}' created successfully")
    logger.info("Connected to MinIO successfully")
    return s3_client


def create_pg_connection():
    logger.info("Connecting to PostgreSQL...")
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        database=PG_DATABASE,
        user=PG_USER,
        password=PG_PASSWORD
    )
    conn.autocommit = True
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS bronze_raw (
            id              SERIAL PRIMARY KEY,
            message_uuid    VARCHAR(36) UNIQUE NOT NULL,
            mqtt_topic      VARCHAR(100),
            ingest_time     TIMESTAMPTZ,
            received_at     TIMESTAMPTZ DEFAULT NOW(),
            raw_payload     JSONB,
            minio_path      TEXT
        );
    """)
    logger.info(f"Table '{BRONZE_TABLE}' is ready")
    logger.info("Connected to PostgreSQL successfully")
    return conn


def build_minio_path(mqtt_topic: str, message_uuid: str, ingest_time: str) -> str:
    dt = datetime.fromisoformat(ingest_time)
    path = (
        f"solar/"
        f"{dt.year}/"
        f"{dt.month:02d}/"
        f"{dt.day:02d}/"
        f"{dt.hour:02d}/"
        f"{mqtt_topic}/"
        f"{message_uuid}.json"
    )
    return path


def save_to_minio(s3_client, message: dict, minio_path: str):
    try:
        json_content = json.dumps(message, indent=2, ensure_ascii=False)
        s3_client.put_object(
            Bucket=MINIO_BUCKET,
            Key=minio_path,
            Body=json_content.encode("utf-8"),
            ContentType="application/json"
        )
        logger.info(f"Saved to MinIO: {MINIO_BUCKET}/{minio_path}")
    except ClientError as e:
        logger.error(f"Failed to save to MinIO: {e}")
        raise


def save_to_postgres(conn, message: dict, minio_path: str):
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            INSERT INTO bronze_raw
                (message_uuid, mqtt_topic, ingest_time, raw_payload, minio_path)
            VALUES
                (%s, %s, %s, %s, %s)
            ON CONFLICT (message_uuid) DO NOTHING;
            """,
            (
                message.get("message_uuid"),
                message.get("mqtt_topic"),
                message.get("ingest_time"),
                json.dumps(message),
                minio_path
            )
        )
        logger.info(f"Saved to PostgreSQL: uuid={message.get('message_uuid', '')[:8]}...")
    except psycopg2.Error as e:
        logger.error(f"Failed to save to PostgreSQL: {e}")
        raise


def process_message(message: dict, s3_client, pg_conn):
    mqtt_topic   = message.get("mqtt_topic", "unknown")
    message_uuid = message.get("message_uuid", str(uuid.uuid4()))
    ingest_time  = message.get("ingest_time", datetime.now(timezone.utc).isoformat())
    minio_path   = build_minio_path(mqtt_topic, message_uuid, ingest_time)
    save_to_minio(s3_client, message, minio_path)
    save_to_postgres(pg_conn, message, minio_path)
    logger.info(f"Message processed | topic: {mqtt_topic} | uuid: {message_uuid[:8]}...")


def create_kafka_consumer():
    logger.info("Connecting to Kafka Consumer...")
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
    )
    logger.info(f"Connected to Kafka | Topic: {KAFKA_TOPIC} | Group: {KAFKA_GROUP_ID}")
    return consumer


def main():
    logger.info("=" * 55)
    logger.info("Starting Bronze Consumer")
    logger.info(f"Kafka Topic  : {KAFKA_TOPIC}")
    logger.info(f"MinIO Bucket : {MINIO_BUCKET}")
    logger.info(f"PG Table     : {BRONZE_TABLE}")
    logger.info("=" * 55)

    s3_client = create_minio_client()
    pg_conn   = create_pg_connection()
    consumer  = create_kafka_consumer()

    logger.info("Waiting for messages from Kafka... (Press Ctrl+C to stop)")

    try:
        for kafka_message in consumer:
            message = kafka_message.value
            logger.info(
                f"New message | "
                f"topic: {message.get('mqtt_topic')} | "
                f"offset: {kafka_message.offset}"
            )
            try:
                process_message(message, s3_client, pg_conn)
            except Exception as e:
                logger.error(f"Failed to process message: {e}")
                logger.error("Skipping this message and continuing...")
                continue

    except KeyboardInterrupt:
        logger.info("Consumer stopped by user")
    except KafkaError as e:
        logger.error(f"Kafka error: {e}")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        logger.info("Closing connections...")
        try:
            consumer.close()
        except:
            pass
        try:
            pg_conn.close()
        except:
            pass
        logger.info("Bronze Consumer stopped. Goodbye!")


if __name__ == "__main__":
    main()