import uvicorn
import redis
import sys
import time
import socket
from app.config import REDIS_HOST, REDIS_PORT, REDIS_PASSWORD, KAFKA_BOOTSTRAP_SERVERS

BANNER = """
======================================================================
  [PANOPTICON] Real-Time Surveillance & Mitigation Engine
======================================================================
"""

def check_redis_connection():
    print(f"[*] Diagnostics: Connecting to Redis Stack at {REDIS_HOST}:{REDIS_PORT}...")
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, password=REDIS_PASSWORD, socket_timeout=2.0)
        r.ping()
        print("[+] Redis Connection: SUCCESSFUL")
        return True
    except Exception as e:
        print(f"[-] Redis Connection: FAILED ({e})")
        print("    Ensure Docker container 'chronos-redis' is running and port 6380 is exposed.")
        return False

def check_kafka_connection():
    print(f"[*] Diagnostics: Checking Kafka Bootstrap Broker at {KAFKA_BOOTSTRAP_SERVERS}...")
    try:
        host, port = KAFKA_BOOTSTRAP_SERVERS.split(":")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2.0)
        s.connect((host, int(port)))
        s.close()
        print("[+] Kafka Broker Connection: SUCCESSFUL")
        return True
    except Exception as e:
        print(f"[-] Kafka Broker Connection: OFFLINE ({e})")
        print("    Surveillance system will boot in LOCAL_MOCK fallback mode (no Kafka required).")
        return False

if __name__ == "__main__":
    print(BANNER)
    
    # Run sanity diagnostics
    redis_ok = check_redis_connection()
    if not redis_ok:
        print("[!] Critical Failure: Cannot initialize without Redis Stack state cache. Exiting.")
        sys.exit(1)
        
    check_kafka_connection()
    print("\n[+] Starting FastAPI Control Room Server on port 8002...")
    print("[+] Dashboard URL: http://localhost:8002")
    print("======================================================================\n")
    
    # Run Uvicorn server
    uvicorn.run("app.server:app", host="127.0.0.1", port=8002, reload=True)
