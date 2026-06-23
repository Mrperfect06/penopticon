import redis
from redis.commands.search.field import TextField, VectorField, TagField, NumericField
from redis.commands.search.index_definition import IndexDefinition, IndexType
from redis.commands.search.query import Query
import numpy as np
import logging
import time
import json
from app.config import REDIS_HOST, REDIS_PORT, REDIS_PASSWORD

logger = logging.getLogger(__name__)

class PanopticonRedis:
    INDEX_NAME = "suspect_idx"
    PREFIX = "suspect:"
    VECTOR_DIM = 128

    def __init__(self):
        self.client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            password=REDIS_PASSWORD,
            decode_responses=True
        )
        self.raw_client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            password=REDIS_PASSWORD,
            decode_responses=False
        )
        self.create_index_if_not_exists()
        self.seed_suspects_if_empty()
        self.register_lua_scripts()

    def create_index_if_not_exists(self):
        try:
            self.client.ft(self.INDEX_NAME).info()
            logger.info("Suspect Vector Index already exists.")
        except redis.exceptions.ResponseError:
            logger.info("Suspect Vector Index not found. Creating index...")
            schema = (
                TagField("id"),
                TextField("name"),
                NumericField("threat_score"),
                TextField("status"),
                VectorField(
                    "biometric_embedding",
                    "HNSW",
                    {
                        "TYPE": "FLOAT32",
                        "DIM": self.VECTOR_DIM,
                        "DISTANCE_METRIC": "COSINE",
                        "INITIAL_CAP": 100,
                    }
                )
            )
            self.client.ft(self.INDEX_NAME).create_index(
                fields=schema,
                definition=IndexDefinition(
                    prefix=[self.PREFIX],
                    index_type=IndexType.HASH
                )
            )
            logger.info("Suspect Vector Index created successfully.")

    def seed_suspects_if_empty(self):
        # Check if we already have suspects seeded
        keys = self.client.keys(f"{self.PREFIX}*")
        if keys:
            logger.info(f"Suspects already exist in Redis ({len(keys)} records). Skipping seeding.")
            return

        logger.info("Seeding suspect database...")
        # We define 5 specific suspects with distinct biometric vectors
        # Generate orthogonal or highly distinguishable unit vectors for 5 suspects
        suspects_data = [
            {"id": "person_1", "name": "Harry Potter", "threat_score": 10.0, "status": "Conformist"},
            {"id": "person_2", "name": "Hermione Granger", "threat_score": 25.0, "status": "Conformist"},
            {"id": "person_3", "name": "Ron Weasley", "threat_score": 45.0, "status": "Suspect"},
            {"id": "person_4", "name": "Severus Snape", "threat_score": 60.0, "status": "Suspect"},
            {"id": "person_5", "name": "Lord Voldemort", "threat_score": 85.0, "status": "Critical"}
        ]

        np.random.seed(42)
        for i, s in enumerate(suspects_data):
            # Create a semi-structured embedding for each person to ensure distinctiveness
            vec = np.zeros(self.VECTOR_DIM, dtype=np.float32)
            # Give each suspect a strong component in a unique dimension
            vec[i * 20] = 1.0
            # Add some random noise
            vec += np.random.randn(self.VECTOR_DIM) * 0.1
            # Normalize to unit length
            vec = vec / np.linalg.norm(vec)

            key = f"{self.PREFIX}{s['id']}"
            
            # Save metadata using decoding client
            self.client.hset(key, mapping={
                "id": s["id"],
                "name": s["name"],
                "threat_score": str(s["threat_score"]),
                "status": s["status"],
                "last_seen_location": "Unknown",
                "last_seen_time": "Never",
                "association_network": json.dumps([])
            })
            # Save vector using raw client
            self.raw_client.hset(key, "biometric_embedding", vec.tobytes())

            logger.info(f"Seeded suspect {s['name']} ({s['id']})")

    def register_lua_scripts(self):
        # Register the dynamic rate limiter Lua script
        lua_script = """
        local zset_key = KEYS[1]
        local suspect_key = KEYS[2]
        local current_time = tonumber(ARGV[1])
        local request_id = ARGV[2]
        local window = tonumber(ARGV[3])

        -- Read threat score
        local threat_score = tonumber(redis.call("HGET", suspect_key, "threat_score") or "0")

        -- Define dynamic limits
        local max_requests = 10
        if threat_score >= 70 then
            max_requests = 0  -- Complete lockdown
        elseif threat_score >= 30 then
            max_requests = 2  -- Heavily throttled
        end

        if max_requests == 0 then
            return {0, tostring(threat_score), tostring(max_requests), "0"}
        end

        -- Clear old logs
        local cutoff = current_time - window
        redis.call("ZREMRANGEBYSCORE", zset_key, 0, cutoff)

        -- Count logs
        local count = redis.call("ZCARD", zset_key)

        if count < max_requests then
            -- Log current request
            redis.call("ZADD", zset_key, current_time, request_id)
            -- Set TTL on rate limit key so it cleans up if idle
            redis.call("EXPIRE", zset_key, window + 5)
            return {1, tostring(threat_score), tostring(max_requests), tostring(count + 1)}
        else
            return {0, tostring(threat_score), tostring(max_requests), tostring(count)}
        end
        """
        self.rate_limit_script = self.client.register_script(lua_script)
        logger.info("Dynamic Rate Limiter Lua script registered with Redis.")

    def search_suspect_by_biometric(self, query_vector: np.ndarray, threshold: float = 0.5) -> dict:
        """Runs vector search to match biometric embedding to a seeded suspect."""
        vector_bytes = query_vector.astype(np.float32).tobytes()
        
        # KNN search on the index
        q = Query(f"*=>[KNN 1 @biometric_embedding $vec_param AS score]") \
            .sort_by("score") \
            .return_fields("id", "name", "threat_score", "status", "score") \
            .dialect(2)
        
        params = {"vec_param": vector_bytes}
        
        try:
            results = self.client.ft(self.INDEX_NAME).search(q, query_params=params)
            if results.docs:
                doc = results.docs[0]
                distance = float(doc.score)
                # Redis Search Cosine score returns (1 - CosineSimilarity), 
                # so 0 means identical, 1 means orthogonal.
                similarity = 1.0 - distance
                
                # Check threshold (if similarity > threshold, we have a match)
                if similarity >= threshold:
                    return {
                        "matched": True,
                        "id": doc.id.split(":")[-1] if ":" in doc.id else doc.id,
                        "name": doc.name,
                        "threat_score": float(doc.threat_score),
                        "status": doc.status,
                        "similarity": similarity
                    }
            
            return {"matched": False}
        except Exception as e:
            logger.error(f"Failed biometric search: {e}")
            return {"matched": False, "error": str(e)}

    def get_suspect_by_id(self, suspect_id: str) -> dict:
        key = f"{self.PREFIX}{suspect_id}"
        raw_data = self.raw_client.hgetall(key)
        if not raw_data:
            return {}
        
        data = {}
        for k, v in raw_data.items():
            k_str = k.decode("utf-8") if isinstance(k, bytes) else k
            if k_str != "biometric_embedding":
                data[k_str] = v.decode("utf-8") if isinstance(v, bytes) else v

        data["threat_score"] = float(data.get("threat_score", 0.0))
        try:
            data["association_network"] = json.loads(data.get("association_network", "[]"))
        except Exception:
            data["association_network"] = []
        return data

    def update_threat_score(self, suspect_id: str, diff: float) -> dict:
        """Modifies threat score, capping it between 0.0 and 100.0, and updates status."""
        key = f"{self.PREFIX}{suspect_id}"
        if not self.client.exists(key):
            return {}

        current_score = float(self.client.hget(key, "threat_score") or 0.0)
        new_score = max(0.0, min(100.0, current_score + diff))
        
        # Calculate new status
        if new_score >= 70.0:
            status = "Critical"
        elif new_score >= 30.0:
            status = "Suspect"
        else:
            status = "Conformist"
            
        self.client.hset(key, mapping={
            "threat_score": str(new_score),
            "status": status
        })
        
        logger.info(f"Updated suspect {suspect_id} score: {current_score:.1f} -> {new_score:.1f} ({status})")
        return {"id": suspect_id, "threat_score": new_score, "status": status}

    def update_last_seen(self, suspect_id: str, location: str):
        key = f"{self.PREFIX}{suspect_id}"
        if self.client.exists(key):
            self.client.hset(key, mapping={
                "last_seen_location": location,
                "last_seen_time": time.strftime("%Y-%m-%d %H:%M:%S")
            })

    def add_association(self, suspect_id: str, associate_id: str):
        """Builds real-time connection graph between citizens spotted together."""
        key = f"{self.PREFIX}{suspect_id}"
        if not self.client.exists(key):
            return

        network_str = self.client.hget(key, "association_network") or "[]"
        try:
            network = json.loads(network_str)
        except Exception:
            network = []

        if associate_id not in network:
            network.append(associate_id)
            self.client.hset(key, "association_network", json.dumps(network))
            logger.info(f"Established surveillance link: {suspect_id} <-> {associate_id}")

    def get_all_suspects(self) -> list:
        keys = self.client.keys(f"{self.PREFIX}*")
        suspects = []
        for k in keys:
            s_id = k.split(":")[-1]
            suspects.append(self.get_suspect_by_id(s_id))
        return sorted(suspects, key=lambda x: x["id"])

    def rate_limit_action(self, suspect_id: str, action_type: str) -> dict:
        """Evaluates whether a suspect can perform an action based on threat score and rate limits."""
        zset_key = f"rate_limit:{suspect_id}:{action_type}"
        suspect_key = f"{self.PREFIX}{suspect_id}"
        
        current_time = time.time()
        request_id = f"{current_time}_{np.random.randint(100000)}"
        window = 60 # 1 minute window
        
        # Execute registered Lua script
        # Keys: [zset_key, suspect_key]
        # Args: [current_time, request_id, window]
        res = self.rate_limit_script(
            keys=[zset_key, suspect_key],
            args=[str(current_time), request_id, str(window)]
        )
        
        # Result format: [allowed (1/0), threat_score, max_requests, current_count]
        allowed = int(res[0]) == 1
        threat_score = float(res[1])
        max_requests = int(res[2])
        current_count = int(res[3])
        
        return {
            "allowed": allowed,
            "threat_score": threat_score,
            "max_requests": max_requests,
            "current_count": current_count,
            "action": action_type,
            "suspect_id": suspect_id
        }
