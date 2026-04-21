import paho.mqtt.client as mqtt
import json
import uuid
import logging
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

MQTT_BROKER = "mqtt.tdengine.com"
MQTT_PORT = 1883
MQTT_TOPICS = ["sites", "inverters", "weather", "grid"]
MQTT_CLIENT_ID = "solar-fleet-producer"

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "raw-solar-data"

def create_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=3,
            retry_backoff_ms=500,
        )
        logger.info("Connected to Kafka successfully")
        return producer
    except KafkaError as e:
        logger.error(f"Failed to connect to Kafka: {e}")
        raise

kafka_producer = create_kafka_producer()

def send_to_kafka(mqtt_topic: str, payload: dict):
    enriched_message = {
        **payload,
        "mqtt_topic": mqtt_topic,
        "ingest_time": datetime.now(timezone.utc).isoformat(),
        "message_uuid": str(uuid.uuid4()),
    }
    try:
        future = kafka_producer.send(KAFKA_TOPIC, value=enriched_message)
        future.get(timeout=10)
        logger.info(f"Message sent | topic: {mqtt_topic} | uuid: {enriched_message['message_uuid'][:8]}...")
    except KafkaError as e:
        logger.error(f"Failed to send message to Kafka: {e}")

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info(f"Connected to MQTT broker: {MQTT_BROKER}")
        for topic in MQTT_TOPICS:
            client.subscribe(topic)
            logger.info(f"Subscribed to topic: {topic}")
    else:
        logger.error(f"Failed to connect to MQTT. Return code: {rc}")

def on_disconnect(client, userdata, rc):
    if rc != 0:
        logger.warning(f"Unexpected disconnection from MQTT (rc={rc}). Reconnecting...")
    else:
        logger.info("Disconnected from MQTT broker")

def on_message(client, userdata, msg):
    logger.info(f"Message received from topic: {msg.topic}")
    try:
        payload_dict = json.loads(msg.payload.decode("utf-8"))
        send_to_kafka(mqtt_topic=msg.topic, payload=payload_dict)
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON message: {e} | raw: {msg.payload}")
    except Exception as e:
        logger.error(f"Unexpected error processing message: {e}")

def main():
    logger.info("=" * 50)
    logger.info("Starting MQTT -> Kafka Producer")
    logger.info(f"MQTT Broker : {MQTT_BROKER}:{MQTT_PORT}")
    logger.info(f"Kafka Topic : {KAFKA_TOPIC}")
    logger.info(f"Topics      : {MQTT_TOPICS}")
    logger.info("=" * 50)

    client = mqtt.Client(client_id=MQTT_CLIENT_ID)
    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect
    client.on_message    = on_message

    try:
        client.connect(host=MQTT_BROKER, port=MQTT_PORT, keepalive=60)
        logger.info("Waiting for messages... (Press Ctrl+C to stop)")
        client.loop_forever()
    except ConnectionRefusedError:
        logger.error("MQTT broker refused the connection")
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        logger.info("Closing connections...")
        try:
            client.disconnect()
        except:
            pass
        try:
            kafka_producer.flush()
            kafka_producer.close()
        except:
            pass
        logger.info("Shutdown complete")

if __name__ == "__main__":
    main()
