import os, json, random, time
from datetime import datetime, timedelta, timezone
from dateutil.tz import gettz
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "siem.raw")
RATE = int(os.getenv("PRODUCE_RATE", "20"))                 # events/sec
DUR  = int(os.getenv("PRODUCE_DURATION_SEC", "0"))          # 0 = run forever
TZ   = gettz(os.getenv("TZ", "UTC"))

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50,
)

hosts = ["web-01", "web-02", "db-01", "vpn-01", "siem-01"]
sources = ["auth", "firewall", "ids", "edr", "vpn"]
users = ["alice", "bob", "carol", "dave", "eve"]
severities = ["low", "medium", "high", "critical"]
messages = [
    "failed login attempt",
    "sudo escalation detected",
    "malware signature match",
    "port scan detected",
    "multiple 401 responses",
    "VPN connection from unusual geo",
    "blocked outbound connection",
    "file integrity change",
    "privileged group membership change",
    "brute-force authentication attempts",
]

def rand_ip():
    return ".".join(str(random.randint(1, 254)) for _ in range(4))

start = time.time()
printed = False
while True:
    now = datetime.now(tz=TZ)
    # sprinkle timestamps across last 72h
    ts = now - timedelta(hours=random.randint(0,72), minutes=random.randint(0,59))
    doc = {
        "@timestamp": ts.isoformat(),
        "host": random.choice(hosts),
        "source": random.choice(sources),
        "severity": random.choices(severities, weights=[60,25,10,5])[0],
        "user": random.choice(users),
        "ip": rand_ip(),
        "message": random.choice(messages),
        "env": "prod",
        "tags": ["poc", "demo"]
    }
    producer.send(TOPIC, doc)
    if not printed:
        print(f"Producing to {TOPIC} at ~{RATE}/sec ..."); printed = True
    time.sleep(1.0 / max(RATE,1))
    if DUR and (time.time() - start) > DUR:
        break

producer.flush()
print("Producer finished.")