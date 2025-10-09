import os
from dotenv import load_dotenv

load_dotenv("../.env")

class Config:

    # MongoDB
    MONGO_DB_HOST = os.getenv("MONGO_DB_HOST", "")

    TYPE_CRAWL = int(os.getenv("TYPE_CRAWL",1))                 # 1: api; 2: browser; 3: both

    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
    KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "")
    KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "")
    KAFKA_SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "")
    KAFKA_SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "")

    API_KEY = os.getenv("API_KEY", "")
    API_KEY_SECRET = os.getenv("API_KEY_SECRET", "")
    ACCESS_TOKEN = os.getenv("ACCESS_TOKEN", "")
    ACCESS_TOKEN_SECRET = os.getenv("ACCESS_TOKEN_SECRET", "")
    BEARER_TOKEN = os.getenv("BEARER_TOKEN", "")

    KAFKA_TOPIC_FORUM = os.getenv("KAFKA_TOPIC_FORUM","")
    KAFKA_TOPIC_FORUM_COMMENT = os.getenv("KAFKA_TOPIC_FORUM_COMMENT","")




