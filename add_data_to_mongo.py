import logging
from connection.mongoDB import MongoDBConnection

# setup logger
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("insert_queries")

def main():
    mongo_db = MongoDBConnection()
    client = mongo_db.get_client()

    collection = client["twitter_db"]["query"]

    queries = [
        # --- Mỹ ---
        "nước Mỹ",
        "Washington, D.C.",
        "America",

        # --- UFO / Aliens ---
        '(UFO OR aliens OR extraterrestrial OR "flying saucer") lang:en',
        '("vật thể bay" OR "người ngoài hành tinh" OR UFO) lang:vi',

        # --- China ---
        'China',
        '(Trung Quốc OR TQ OR Hoa Kỳ vs Trung Quốc) lang:vi',

        # --- Vietnam ---
        '(Vietnam OR "Viet Nam" OR Vietnamese) lang:en',
        '(Việt Nam OR VN OR "lịch sử Việt Nam") lang:vi',

        # --- Japan History ---
        '(Japan OR Japanese OR "World War 2 Japan" OR "Samurai history") lang:en',
        '(Nhật Bản OR "lịch sử Nhật Bản" OR samurai) lang:vi',

        # --- Space / Aerospace ---
        '(space OR "outer space" OR astronomy OR universe) lang:en',
        '(NASA OR "space exploration" OR rocket OR "space station") lang:en',
        '(vũ trụ OR thiên văn OR không gian OR "trạm vũ trụ") lang:vi',
    ]

    # Insert vào collection
    for q in queries:
        collection.insert_one({
            "query": q,
            "status": False
        })
        logger.info(f"Inserted query: {q}")

    mongo_db.close()


def clear_queries():
    mongo_db = MongoDBConnection()
    client = mongo_db.get_client()
    collection = client["twitter_db"]["query"]

    # Xóa tất cả documents trong collection
    result = collection.delete_many({})
    print(f"Deleted {result.deleted_count} documents.")

    mongo_db.close()
if __name__ == "__main__":
    main()
    #clear_queries()