import os
from dotenv import load_dotenv

load_dotenv()

# Redis settings
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6380"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "chronos_secret")

# Kafka settings
USE_KAFKA = os.getenv("USE_KAFKA", "false").lower() == "true"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Kafka Topics
TOPIC_CCTV = "surveillance-cctv"
TOPIC_GPS = "surveillance-gps"
TOPIC_FINANCE = "surveillance-finance"
TOPIC_SOCIAL = "surveillance-social"

ALL_TOPICS = [TOPIC_CCTV, TOPIC_GPS, TOPIC_FINANCE, TOPIC_SOCIAL]

# System configuration
THREAT_THRESHOLD_MEDIUM = 30.0
THREAT_THRESHOLD_HIGH = 70.0
