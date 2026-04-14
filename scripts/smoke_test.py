"""Smoke test: valida conectividad a MongoDB Atlas y Confluent Kafka desde EC2."""
import os
import sys
from dotenv import load_dotenv

load_dotenv()

ok = True

# MongoDB
try:
    from pymongo import MongoClient
    uri = os.environ["MONGODB_URI"]
    db_name = os.environ.get("MONGODB_DATABASE", "sunat_demo")
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    info = client.admin.command("hello")
    print(f"[OK] MongoDB Atlas: setName={info.get('setName')} primary={info.get('primary')} maxWire={info.get('maxWireVersion')}")
    print(f"[OK] DB '{db_name}' colecciones: {client[db_name].list_collection_names()[:5]}")
except Exception as e:
    print(f"[FAIL] MongoDB: {e}")
    ok = False

# Kafka
try:
    from confluent_kafka.admin import AdminClient
    cfg = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
        "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
    }
    admin = AdminClient(cfg)
    md = admin.list_topics(timeout=10)
    print(f"[OK] Confluent Kafka: brokers={len(md.brokers)} topics={len(md.topics)}")
    target = os.environ.get("KAFKA_TOPIC")
    if target:
        print(f"[INFO] Topic '{target}' {'EXISTE' if target in md.topics else 'NO existe (se creará en runtime)'}")
except Exception as e:
    print(f"[FAIL] Kafka: {e}")
    ok = False

sys.exit(0 if ok else 1)
