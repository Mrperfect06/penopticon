from confluent_kafka import Consumer
import json
import time
import threading
import logging
import numpy as np
from app.config import (
    USE_KAFKA, KAFKA_BOOTSTRAP_SERVERS, TOPIC_CCTV, TOPIC_GPS, TOPIC_FINANCE, TOPIC_SOCIAL, ALL_TOPICS
)
from app.redis_client import PanopticonRedis
from app.ai_engine import PanopticonAIEngine

logger = logging.getLogger(__name__)

class PanopticonConsumer:
    def __init__(self, redis_client: PanopticonRedis, ai_engine: PanopticonAIEngine, server_callback=None):
        self.redis_client = redis_client
        self.ai_engine = ai_engine
        self.server_callback = server_callback # Used to push live updates to FastAPI WebSockets

        conf = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "panopticon-ingestion-group",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True
        }

        self.kafka_active = False
        
        if not USE_KAFKA:
            logger.info("Kafka integration disabled via config (USE_KAFKA=false). Running in LOCAL_MOCK consumer mode.")
            self.running = False
            self.thread = None
            return

        try:
            import socket
            host, port = KAFKA_BOOTSTRAP_SERVERS.split(":")
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1.0)
            s.connect((host, int(port)))
            s.close()
            
            self.consumer = Consumer(conf)
            self.consumer.subscribe(ALL_TOPICS)
            self.kafka_active = True
            logger.info("Kafka Consumer successfully subscribed to surveillance topics.")
        except Exception as e:
            self.kafka_active = False
            logger.warning(f"Failed to connect to Kafka at {KAFKA_BOOTSTRAP_SERVERS}: {e}. Running in LOCAL_MOCK consumer mode.")

        self.running = False
        self.thread = None

    def broadcast(self, event_type: str, data: dict):
        """Sends data up to the FastAPI server callback (WebSockets)."""
        if self.server_callback:
            self.server_callback(event_type, data)

    def process_cctv(self, suspect_id_key: str, event: dict):
        """Processes facial recognition vectors from CCTV camera feeds."""
        embedding = np.array(event["biometric_embedding"], dtype=np.float32)
        
        # 1. Search Suspect via Redis Vector DB Search
        match_result = self.redis_client.search_suspect_by_biometric(embedding, threshold=0.5)
        
        if match_result["matched"]:
            suspect_id = match_result["id"]
            name = match_result["name"]
            similarity = match_result["similarity"]
            
            # Update location and time in Redis
            self.redis_client.update_last_seen(suspect_id, event["location"])
            
            # Broadcast de-anonymization match
            log_msg = f"🔍 biometrics matched: {name} ({suspect_id}) detected at {event['location']} (Confidence: {similarity*100:.1f}%)"
            logger.info(log_msg)
            
            broadcast_data = {
                "timestamp": event["timestamp"],
                "suspect_id": suspect_id,
                "name": name,
                "camera_id": event["camera_id"],
                "location": event["location"],
                "similarity": similarity,
                "lat": event["lat"],
                "lon": event["lon"],
                "threat_score": match_result["threat_score"],
                "status": match_result["status"],
                "log": log_msg
            }
            self.broadcast("cctv_match", broadcast_data)

            # 2. Check Coordinated Association: Has any other suspect been here in the last 120 seconds?
            recent_key = f"location:recent:{event['location'].replace(' ', '_')}"
            
            # Fetch previous sightings at this location
            recent_sightings = self.redis_client.client.hgetall(recent_key) or {}
            current_time = time.time()
            
            for other_id, s_time_str in recent_sightings.items():
                if other_id != suspect_id:
                    s_time = float(s_time_str)
                    if current_time - s_time < 120: # 2 minutes
                        # Established dynamic association link!
                        self.redis_client.add_association(suspect_id, other_id)
                        self.redis_client.add_association(other_id, suspect_id)
                        
                        # Apply threat score boost to both for illicit assembly
                        self.redis_client.update_threat_score(suspect_id, 10.0)
                        self.redis_client.update_threat_score(other_id, 10.0)
                        
                        other_suspect = self.redis_client.get_suspect_by_id(other_id)
                        assoc_msg = f"⚠️ illicit assembly alert: {name} and {other_suspect.get('name', other_id)} spotted meeting at {event['location']}"
                        logger.warning(assoc_msg)
                        
                        self.broadcast("association_alert", {
                            "timestamp": current_time,
                            "suspect_a": suspect_id,
                            "name_a": name,
                            "suspect_b": other_id,
                            "name_b": other_suspect.get("name", "Unknown"),
                            "location": event["location"],
                            "log": assoc_msg
                        })

            # Record this suspect's presence at the location
            self.redis_client.client.hset(recent_key, suspect_id, str(current_time))
            self.redis_client.client.expire(recent_key, 300) # Expire entry in 5 minutes
            
        else:
            # Unidentified subject
            log_msg = f"👤 biometric scan: Unknown Citizen detected at {event['location']}. Profile unmatched."
            logger.info(log_msg)
            self.broadcast("cctv_unmatched", {
                "timestamp": event["timestamp"],
                "camera_id": event["camera_id"],
                "location": event["location"],
                "log": log_msg
            })

    def process_gps(self, suspect_id: str, event: dict):
        """Processes geolocation telemetry and executes spatial-temporal anomaly evaluation."""
        if not suspect_id.startswith("person_"):
            return # Skip untracked entities

        # Retrieve previous position coordinates from Redis
        history_key = f"gps:latest:{suspect_id}"
        prev_data = self.redis_client.client.hgetall(history_key)
        
        curr_loc = {
            "lat": event["lat"],
            "lon": event["lon"],
            "timestamp": event["timestamp"]
        }
        
        # Run spatial anomaly analysis
        if prev_data:
            analysis = self.ai_engine.analyze_movement(prev_data, curr_loc)
            if analysis["anomaly_detected"]:
                # Increment threat score
                score_update = self.redis_client.update_threat_score(suspect_id, analysis["threat_diff"])
                suspect_profile = self.redis_client.get_suspect_by_id(suspect_id)
                
                log_msg = f"🚨 spatial anomaly [{analysis['anomaly_type'].upper()}]: {suspect_profile.get('name')} score increased by +{analysis['threat_diff']} (Speed: {analysis['speed_kph']:.1f} km/h)"
                logger.warning(log_msg)
                
                self.broadcast("spatial_anomaly", {
                    "timestamp": event["timestamp"],
                    "suspect_id": suspect_id,
                    "name": suspect_profile.get("name"),
                    "anomaly_type": analysis["anomaly_type"],
                    "speed_kph": analysis["speed_kph"],
                    "distance_km": analysis["distance_km"],
                    "threat_score": score_update.get("threat_score"),
                    "status": score_update.get("status"),
                    "log": log_msg
                })
        
        # Save current location as previous location
        self.redis_client.client.hset(history_key, mapping=curr_loc)

    def process_finance(self, suspect_id: str, event: dict):
        """Processes transaction transactions and executes threat-based rate limiting checks."""
        if not suspect_id.startswith("person_"):
            return

        suspect_profile = self.redis_client.get_suspect_by_id(suspect_id)
        name = suspect_profile.get("name", "Unknown Suspect")

        # 1. RUN LUA DYNAMIC RATE LIMITER IN REDIS
        limit_check = self.redis_client.rate_limit_action(suspect_id, "finance")
        
        if limit_check["allowed"]:
            # Action is permitted. Run AI anomaly classification on purchase
            analysis = self.ai_engine.analyze_financial_anomaly(event["amount"], event["merchant"], event["merchant"])
            
            # Apply threat change
            score_update = self.redis_client.update_threat_score(suspect_id, analysis["threat_diff"])
            
            status = score_update.get("status", suspect_profile.get("status"))
            threat_score = score_update.get("threat_score", suspect_profile.get("threat_score"))

            if analysis["anomaly_detected"]:
                log_msg = f"💸 transaction flagged: {name} purchased at {event['merchant']} (${event['amount']}). Threat increased (+{analysis['threat_diff']})."
                logger.warning(log_msg)
            else:
                log_msg = f"💳 transaction approved: {name} charged ${event['amount']} at {event['merchant']} (Limit: {limit_check['current_count']}/{limit_check['max_requests']})"
                logger.info(log_msg)

            self.broadcast("transaction_processed", {
                "timestamp": event["timestamp"],
                "suspect_id": suspect_id,
                "name": name,
                "amount": event["amount"],
                "merchant": event["merchant"],
                "allowed": True,
                "threat_score": threat_score,
                "status": status,
                "log": log_msg,
                "rate_limit_info": f"{limit_check['current_count']}/{limit_check['max_requests']}"
            })
        else:
            # BLOCKED BY THE DYNAMIC RATE LIMITER LUA SCRIPT!
            # High threat suspects get their transactions blocked completely or throttled.
            # Block violation penalty
            score_update = self.redis_client.update_threat_score(suspect_id, 5.0)
            
            log_msg = f"⛔ TRANSACTION BLOCKED: {name} denied purchase of ${event['amount']} at {event['merchant']}. Suspect Threat Score too high ({limit_check['threat_score']:.1f}). LOCKDOWN ENFORCED."
            logger.critical(log_msg)

            self.broadcast("transaction_processed", {
                "timestamp": event["timestamp"],
                "suspect_id": suspect_id,
                "name": name,
                "amount": event["amount"],
                "merchant": event["merchant"],
                "allowed": False,
                "threat_score": score_update.get("threat_score", limit_check["threat_score"]),
                "status": score_update.get("status", "Critical"),
                "log": log_msg,
                "rate_limit_info": f"LOCKED ({limit_check['current_count']}/{limit_check['max_requests']})"
            })

    def process_social(self, suspect_id: str, event: dict):
        """Processes social feeds and runs NLP classification for subversive thought crime."""
        if not suspect_id.startswith("person_"):
            return

        suspect_profile = self.redis_client.get_suspect_by_id(suspect_id)
        name = suspect_profile.get("name", "Unknown Suspect")

        # Run AI text classification
        analysis = self.ai_engine.analyze_social_post(event["text"])
        
        # Update threat score
        score_update = self.redis_client.update_threat_score(suspect_id, analysis["threat_diff"])
        
        threat_score = score_update.get("threat_score", suspect_profile.get("threat_score"))
        status = score_update.get("status", suspect_profile.get("status"))

        if analysis["is_subversive"]:
            log_msg = f"🚨 SUBVERSIVE THOUGHT CRIME: {name} posted: \"{event['text']}\". Threat score spiked (+{analysis['threat_diff']:.1f})"
            logger.warning(log_msg)
        else:
            log_msg = f"🗣️ compliant post: {name} posted: \"{event['text']}\". Reputation score improved (-2.5)"
            logger.info(log_msg)

        self.broadcast("social_processed", {
            "timestamp": event["timestamp"],
            "suspect_id": suspect_id,
            "name": name,
            "handle": event["handle"],
            "text": event["text"],
            "is_subversive": analysis["is_subversive"],
            "threat_score": threat_score,
            "status": status,
            "log": log_msg
        })

    def process_kafka_message(self, msg):
        """Dispatches a consumed Kafka message to its respective topic handler."""
        topic = msg.topic()
        key = msg.key().decode("utf-8") if msg.key() else "unknown"
        event = json.loads(msg.value().decode("utf-8"))

        if topic == TOPIC_CCTV:
            self.process_cctv(key, event)
        elif topic == TOPIC_GPS:
            self.process_gps(key, event)
        elif topic == TOPIC_FINANCE:
            self.process_finance(key, event)
        elif topic == TOPIC_SOCIAL:
            self.process_social(key, event)

    def poll_mock_queue(self):
        """Polls events from the producer's internal queue when Kafka is not running."""
        if hasattr(self, "producer_instance") and self.producer_instance:
            while len(self.producer_instance.mock_queue) > 0:
                event = self.producer_instance.mock_queue.pop(0)
                topic = event["topic"]
                key = event["key"]
                val = event["value"]
                
                class MockMsg:
                    def __init__(self, t, k, v):
                        self._t = t
                        self._k = k
                        self._v = v
                    def topic(self): return self._t
                    def key(self): return self._k.encode("utf-8") if isinstance(self._k, str) else self._k
                    def value(self): return json.dumps(self._v).encode("utf-8")
                
                msg = MockMsg(topic, key, val)
                try:
                    self.process_kafka_message(msg)
                except Exception as e:
                    logger.error(f"Error processing mock message: {e}")

    def run_consumer_loop(self):
        """Primary consumption execution thread."""
        logger.info("Panopticon Ingestion Consumer loop started.")
        while self.running:
            if self.kafka_active:
                # Actual Kafka consumption
                msg = self.consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    logger.error(f"Kafka consumer error: {msg.error()}")
                    continue
                try:
                    self.process_kafka_message(msg)
                except Exception as e:
                    logger.error(f"Failed to process Kafka message: {e}", exc_info=True)
            else:
                # LOCAL_MOCK consumption
                self.poll_mock_queue()
                time.sleep(0.5)

    def start_consumer(self):
        if not self.running:
            self.running = True
            self.thread = threading.Thread(target=self.run_consumer_loop, daemon=True)
            self.thread.start()
            logger.info("Background Stream Ingestion Consumer thread launched.")

    def stop_consumer(self):
        self.running = False
        if self.thread:
            self.thread.join(timeout=3.0)
            logger.info("Stream Ingestion Consumer stopped.")
        if self.kafka_active:
            try:
                self.consumer.close()
            except Exception as e:
                logger.error(f"Error closing consumer: {e}")
