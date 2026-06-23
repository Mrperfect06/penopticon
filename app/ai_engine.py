import numpy as np
import logging
import math
from app.config import THREAT_THRESHOLD_MEDIUM, THREAT_THRESHOLD_HIGH

logger = logging.getLogger(__name__)

# List of words indicative of subversive activity
SUBVERSIVE_KEYWORDS = [
    "panopticon", "hack", "protest", "ministry", "rebellion", 
    "conspiracy", "escape", "rebel", "freedom", "underground", 
    "down with", "system", "collectives", "resist", "revolt"
]

class PanopticonAIEngine:
    def __init__(self):
        logger.info("Panopticon AI/ML Engine initialized.")

    def analyze_social_post(self, text: str) -> dict:
        """Determines if a post is subversive and calculates threat score changes."""
        text_lower = text.lower()
        matched_words = [word for word in SUBVERSIVE_KEYWORDS if word in text_lower]
        
        is_subversive = len(matched_words) > 0
        
        # Calculate impact on suspect's score
        if is_subversive:
            # More matched words = higher threat multiplier
            threat_diff = 15.0 + (len(matched_words) - 1) * 5.0
            threat_diff = min(35.0, threat_diff) # Cap max single post threat
            reason = f"Subversive post detected (Keywords: {', '.join(matched_words)})"
        else:
            threat_diff = -2.5 # Good behavior reduces threat score slowly
            reason = "Conformist post detected (No anomalies)"

        return {
            "is_subversive": is_subversive,
            "threat_diff": threat_diff,
            "reason": reason,
            "score_confidence": 0.95 if is_subversive else 0.80
        }

    def calculate_haversine_distance(self, lat1, lon1, lat2, lon2) -> float:
        """Calculates distance between two coordinate pairs in kilometers."""
        # Radius of the Earth in km
        R = 6371.0
        
        dlat = math.radians(lat2 - lat1)
        dlon = math.radians(lon2 - lon1)
        
        a = (math.sin(dlat / 2) ** 2 + 
             math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * 
             math.sin(dlon / 2) ** 2)
        
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
        distance = R * c
        return distance

    def analyze_movement(self, prev_loc: dict, curr_loc: dict) -> dict:
        """Runs spatial-temporal anomaly checks comparing previous and current positions."""
        if not prev_loc or not curr_loc:
            return {"anomaly_detected": False}

        lat1, lon1 = float(prev_loc["lat"]), float(prev_loc["lon"])
        lat2, lon2 = float(curr_loc["lat"]), float(curr_loc["lon"])
        
        t1 = float(prev_loc["timestamp"])
        t2 = float(curr_loc["timestamp"])

        time_diff_sec = t2 - t1
        if time_diff_sec <= 0:
            return {"anomaly_detected": False}

        distance_km = self.calculate_haversine_distance(lat1, lon1, lat2, lon2)
        time_diff_hours = time_diff_sec / 3600.0
        
        # Calculate speed in km/h
        speed_kph = distance_km / time_diff_hours
        
        anomaly_detected = False
        anomaly_type = None
        threat_diff = 0.0
        reason = ""

        # Speeds exceeding realistic human thresholds in urban areas (e.g. > 130 km/h is speeding)
        # Speeds exceeding supersonic thresholds (e.g., > 1000 km/h) suggest impossible teleportation/evasion
        if speed_kph > 1000.0:
            anomaly_detected = True
            anomaly_type = "impossible_travel"
            threat_diff = 30.0
            reason = f"Impossible Teleportation Detected! Speed: {speed_kph:.1f} km/h (Covered {distance_km:.2f} km in {time_diff_sec:.1f}s)"
        elif speed_kph > 140.0:
            anomaly_detected = True
            anomaly_type = "excessive_speed"
            threat_diff = 12.0
            reason = f"High Velocity Evasion Alert! Speed: {speed_kph:.1f} km/h in restricted zone"
        
        return {
            "anomaly_detected": anomaly_detected,
            "anomaly_type": anomaly_type,
            "threat_diff": threat_diff,
            "reason": reason,
            "speed_kph": speed_kph,
            "distance_km": distance_km,
            "time_diff_sec": time_diff_sec
        }

    def analyze_financial_anomaly(self, amount: float, merchant: str, location_name: str) -> dict:
        """Flags suspicious purchase categories or extremely high transactions."""
        is_anomaly = False
        threat_diff = -1.0 # Standard purchase decays threat slightly as standard compliance
        reason = "Compliant transaction"

        suspicious_merchants = ["Banned Book Dealer", "Security Mask Emporium", "Cybernet Cybercafe"]
        
        if merchant in suspicious_merchants:
            is_anomaly = True
            threat_diff = 18.0
            reason = f"Purchase at blacklisted supplier: {merchant} (${amount})"
        elif amount > 1000.0:
            is_anomaly = True
            threat_diff = 20.0
            reason = f"Unusual high-value ledger transfer: ${amount}"

        return {
            "anomaly_detected": is_anomaly,
            "threat_diff": threat_diff,
            "reason": reason
        }
