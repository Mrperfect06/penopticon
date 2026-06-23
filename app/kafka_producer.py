from confluent_kafka import Producer
import json
import time
import numpy as np
import threading
import logging
from app.config import USE_KAFKA, KAFKA_BOOTSTRAP_SERVERS, TOPIC_CCTV, TOPIC_GPS, TOPIC_FINANCE, TOPIC_SOCIAL

logger = logging.getLogger(__name__)

# Predefined locations in our simulated Orwellian City (Neo-London)
LOCATIONS = [
    {"name": "Central Plaza", "lat": 51.5074, "lon": -0.1278},
    {"name": "Victory Square", "lat": 51.5120, "lon": -0.1320},
    {"name": "Ministry of Truth Entrance", "lat": 51.5030, "lon": -0.1190},
    {"name": "Sector 4 Train Station", "lat": 51.5180, "lon": -0.1410},
    {"name": "Underground Shelter", "lat": 51.4980, "lon": -0.1350},
    {"name": "Security Checkpoint B", "lat": 51.5220, "lon": -0.1150},
    {"name": "Chestnut Tree Cafe", "lat": 51.5050, "lon": -0.1290}
]

MERCHANTS = [
    "Government Ration Dispensary",
    "Victory Gin Bar",
    "Ministry Storehouse",
    "Banned Book Dealer",
    "Security Mask Emporium",
    "Cybernet Cybercafe"
]

NORMAL_POSTS = [
    "A beautiful day of service to the Collective.",
    "Rations increased this week, praise the leadership!",
    "Commute on the Sector 4 line was efficient today.",
    "Leaving work at the processing plant.",
    "Watching the evening news broadcast in the square."
]

SUBVERSIVE_POSTS = [
    "Down with the Panopticon. They see everything.",
    "Organizing the meeting tonight at the Underground Shelter. Bring masks.",
    "We need to hack the biometric ledger and erase our histories.",
    "The Ministry is lying about the numbers. The rebellion is growing.",
    "Do you feel like we are living in a cage? Wake up!"
]

class PanopticonProducer:
    def __init__(self):
        self.suspect_ids = ["person_1", "person_2", "person_3", "person_4", "person_5"]
        self.suspect_names = {
            "person_1": "Harry Potter",
            "person_2": "Hermione Granger",
            "person_3": "Ron Weasley",
            "person_4": "Severus Snape",
            "person_5": "Lord Voldemort"
        }
        # Pre-generate biometric embeddings matching the seeding in redis_client.py
        self.suspect_embeddings = {}
        np.random.seed(42)
        for i, s_id in enumerate(self.suspect_ids):
            vec = np.zeros(128, dtype=np.float32)
            vec[i * 20] = 1.0
            vec += np.random.randn(128) * 0.1
            vec = vec / np.linalg.norm(vec)
            self.suspect_embeddings[s_id] = vec.tolist()

        self.running = False
        self.thread = None
        self.kafka_active = False
        self.mock_queue = []
        
        # Seed initial locations for smooth pathing
        self.citizen_positions = {}
        for s_id in self.suspect_ids + ["unmonitored_1", "unmonitored_2"]:
            loc = np.random.choice(LOCATIONS)
            self.citizen_positions[s_id] = {
                "lat": loc["lat"],
                "lon": loc["lon"],
                "location_name": loc["name"]
            }

        if not USE_KAFKA:
            logger.info("Kafka integration disabled via config (USE_KAFKA=false). Running in LOCAL_MOCK mode.")
            return

        conf = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "panopticon-simulator",
            # Tuning settings for reliability and speed
            "acks": "all",
            "retries": 5
        }

        try:
            import socket
            host, port = KAFKA_BOOTSTRAP_SERVERS.split(":")
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1.0)
            s.connect((host, int(port)))
            s.close()
            
            self.producer = Producer(conf)
            self.kafka_active = True
            logger.info("Kafka Producer successfully initialized.")
        except Exception as e:
            self.kafka_active = False
            logger.warning(f"Failed to connect to Kafka at {KAFKA_BOOTSTRAP_SERVERS}: {e}. Running in LOCAL_MOCK fallback mode.")

    def send_message(self, topic: str, key: str, value: dict):
        payload = json.dumps(value).encode("utf-8")
        if self.kafka_active:
            try:
                self.producer.produce(topic, key=key.encode("utf-8"), value=payload)
                self.producer.poll(0)
            except Exception as e:
                logger.error(f"Error producing to topic {topic}: {e}")
        else:
            event = {"topic": topic, "key": key, "value": value, "timestamp": time.time()}
            self.mock_queue.append(event)
            # Cap size of mock queue to prevent memory leak
            if len(self.mock_queue) > 1000:
                self.mock_queue.pop(0)

    def update_citizen_position(self, citizen_id: str) -> dict:
        """Simulates smooth movement around Neo-London with very small offsets to avoid teleportation flags."""
        if citizen_id not in self.citizen_positions:
            loc = np.random.choice(LOCATIONS)
            self.citizen_positions[citizen_id] = {
                "lat": loc["lat"],
                "lon": loc["lon"],
                "location_name": loc["name"]
            }
            
        pos = self.citizen_positions[citizen_id]
        # Random step in coordinate system (approx 15-30 meters per step)
        pos["lat"] += np.random.uniform(-0.0002, 0.0002)
        pos["lon"] += np.random.uniform(-0.0002, 0.0002)
        
        # Neo-London bounds clamp
        pos["lat"] = max(51.49, min(51.53, pos["lat"]))
        pos["lon"] = max(-0.15, min(-0.11, pos["lon"]))
        
        # Find nearest location name
        closest_loc = LOCATIONS[0]
        min_dist = 999999.0
        for loc in LOCATIONS:
            dist = (pos["lat"] - loc["lat"])**2 + (pos["lon"] - loc["lon"])**2
            if dist < min_dist:
                min_dist = dist
                closest_loc = loc
                
        pos["location_name"] = closest_loc["name"]
        return pos

    def trigger_cctv(self, citizen_id: str, location_idx: int = None):
        """Simulates a CCTV facial scan spotting a citizen."""
        if location_idx is not None:
            loc = LOCATIONS[location_idx]
            self.citizen_positions[citizen_id] = {
                "lat": loc["lat"],
                "lon": loc["lon"],
                "location_name": loc["name"]
            }
        else:
            loc = self.update_citizen_position(citizen_id)
            
        # Determine embedding
        if citizen_id in self.suspect_embeddings:
            # Match Suspect
            base_vec = np.array(self.suspect_embeddings[citizen_id], dtype=np.float32)
            noise = np.random.randn(128) * 0.02
            embedding = (base_vec + noise)
            embedding = (embedding / np.linalg.norm(embedding)).tolist()
            name = self.suspect_names[citizen_id]
        else:
            # Unmonitored citizen
            vec = np.random.randn(128)
            embedding = (vec / np.linalg.norm(vec)).tolist()
            name = "Unknown Citizen"

        event = {
            "timestamp": time.time(),
            "camera_id": f"CAM_{np.random.randint(100, 999)}",
            "location": loc["location_name"] if "location_name" in loc else loc["name"],
            "lat": loc["lat"],
            "lon": loc["lon"],
            "biometric_embedding": embedding,
            "input_name_hint": name
        }
        self.send_message(TOPIC_CCTV, citizen_id, event)

    def trigger_gps(self, citizen_id: str, lat: float = None, lon: float = None):
        """Simulates GPS tracking telemetry."""
        if lat is None or lon is None:
            loc = self.update_citizen_position(citizen_id)
            lat = loc["lat"]
            lon = loc["lon"]
        else:
            # Record teleport/override position
            if citizen_id in self.citizen_positions:
                self.citizen_positions[citizen_id]["lat"] = lat
                self.citizen_positions[citizen_id]["lon"] = lon

        event = {
            "timestamp": time.time(),
            "device_id": f"DEV_{citizen_id.split('_')[-1]}",
            "lat": lat,
            "lon": lon
        }
        self.send_message(TOPIC_GPS, citizen_id, event)

    def trigger_finance(self, citizen_id: str, amount: float = None, merchant: str = None, lat: float = None, lon: float = None):
        """Simulates credit/ledger transaction transaction."""
        if lat is None or lon is None:
            loc = self.update_citizen_position(citizen_id)
            lat = loc["lat"]
            lon = loc["lon"]
            location_name = loc["location_name"]
        else:
            location_name = "Manual Location Override"

        event = {
            "timestamp": time.time(),
            "card_id": f"CARD_{citizen_id.split('_')[-1]}",
            "amount": round(amount or np.random.uniform(5.0, 150.0), 2),
            "merchant": merchant or np.random.choice(MERCHANTS),
            "lat": lat,
            "lon": lon
        }
        self.send_message(TOPIC_FINANCE, citizen_id, event)

    def trigger_social(self, citizen_id: str, text: str = None, is_subversive: bool = False):
        """Simulates citizen publishing a social media post."""
        if text is None:
            if is_subversive or (citizen_id in ["person_4", "person_5"] and np.random.rand() > 0.5):
                text = np.random.choice(SUBVERSIVE_POSTS)
            else:
                text = np.random.choice(NORMAL_POSTS)

        event = {
            "timestamp": time.time(),
            "handle": f"@{self.suspect_names.get(citizen_id, 'citizen').lower().replace(' ', '')}",
            "text": text,
            "platform": "WhisperChat"
        }
        self.send_message(TOPIC_SOCIAL, citizen_id, event)

    def trigger_anomaly(self, suspect_id: str, anomaly_type: str):
        """Manually force high-threat correlated actions to test de-anonymization and dynamic rate limiting."""
        logger.info(f"Forcing anomaly [{anomaly_type}] for suspect: {suspect_id}")
        
        if anomaly_type == "subversive_broadcast":
            # Post multiple subversive articles and log cctv
            self.trigger_social(suspect_id, is_subversive=True)
            time.sleep(0.1)
            self.trigger_social(suspect_id, text="REFUSE CONFORMITY! HACK THE LEDGERS!", is_subversive=True)
            self.trigger_cctv(suspect_id, location_idx=4) # Underground Shelter
            
        elif anomaly_type == "impossible_travel":
            # swiped in central London, GPS in Tokyo or just opposite ends of London within 1s
            # Location 1: Ministry of Truth
            loc1 = LOCATIONS[2]
            # Location 2: Sector 4 Station (far away relative to speed)
            loc2 = LOCATIONS[3]
            
            self.trigger_finance(suspect_id, amount=1984.0, merchant="Security Mask Emporium", lat=loc1["lat"], lon=loc1["lon"])
            # Immediately trigger a GPS ping far away
            self.trigger_gps(suspect_id, lat=loc2["lat"] + 0.1, lon=loc2["lon"] - 0.1)
            
        elif anomaly_type == "coordinated_meeting":
            # Spot two suspects at the same camera at the same time
            other_suspect = "person_1" if suspect_id != "person_1" else "person_2"
            meeting_loc_idx = 4 # Underground Shelter
            
            self.trigger_cctv(suspect_id, location_idx=meeting_loc_idx)
            self.trigger_cctv(other_suspect, location_idx=meeting_loc_idx)
            self.trigger_gps(suspect_id, lat=LOCATIONS[meeting_loc_idx]["lat"], lon=LOCATIONS[meeting_loc_idx]["lon"])
            self.trigger_gps(other_suspect, lat=LOCATIONS[meeting_loc_idx]["lat"], lon=LOCATIONS[meeting_loc_idx]["lon"])

        elif anomaly_type == "protest_rsvp":
            self.trigger_social(suspect_id, text="RSVP Confirmed: Protest against the Panopticon tonight at Central Plaza.", is_subversive=True)
            self.trigger_cctv(suspect_id, location_idx=0) # Central Plaza
            self.trigger_finance(suspect_id, amount=45.50, merchant="Security Mask Emporium")

    def run_loop(self):
        """Continuously generates typical citizen traffic in the background."""
        logger.info("Simulation Event Loop started.")
        while self.running:
            try:
                # 1. CCTV Face Sighting (spotted 70% suspects, 30% random people)
                if np.random.rand() < 0.6:
                    citizen = np.random.choice(self.suspect_ids + ["unmonitored_1", "unmonitored_2"])
                    self.trigger_cctv(citizen)

                # 2. GPS telemetries
                if np.random.rand() < 0.8:
                    s_id = np.random.choice(self.suspect_ids)
                    self.trigger_gps(s_id)

                # 3. Ledger transaction swipes
                if np.random.rand() < 0.4:
                    s_id = np.random.choice(self.suspect_ids)
                    self.trigger_finance(s_id)

                # 4. Social feeds
                if np.random.rand() < 0.3:
                    s_id = np.random.choice(self.suspect_ids)
                    self.trigger_social(s_id)

                if self.kafka_active:
                    self.producer.flush(0.1)

                time.sleep(1.5) # Speed of simulation
            except Exception as e:
                logger.error(f"Error in simulation loop: {e}")
                time.sleep(2.0)

    def start_simulation(self):
        if not self.running:
            self.running = True
            self.thread = threading.Thread(target=self.run_loop, daemon=True)
            self.thread.start()
            logger.info("Background Citizen Activity Simulator thread launched.")

    def stop_simulation(self):
        self.running = False
        if self.thread:
            self.thread.join(timeout=3.0)
            logger.info("Citizen Activity Simulator stopped.")
