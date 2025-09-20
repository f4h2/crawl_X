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
        '("world war 2" OR "WW2" OR "WWII") lang:en',
        '("world war 1" OR "WW1" OR "WWI") lang:en',

        # Aliens (tổng quát)
        '(aliens OR UFO OR extraterrestrial OR "flying saucer") lang:en',

        # Aircraft technology (tổng quát)
        '("aircraft technology" OR aerospace OR "fighter jets" OR aviation) lang:en',

        # Aliens từ Trump hoặc Musk
        '(aliens OR UFO OR extraterrestrial) (from:realDonaldTrump OR from:elonmusk) lang:en',

        # Công nghệ hàng không/vũ trụ từ Musk
        '("aircraft technology" OR aerospace OR rocket OR "fighter jet") from:elonmusk lang:en',

        # Chính trị / bầu cử từ Trump
        '(election OR democracy OR politics OR "fake news") from:realDonaldTrump lang:en',

        # Việt Tân (tiếng Việt)
        '"Việt Tân" lang:vi'
    ]

    # Insert vào collection
    for q in queries:
        collection.insert_one({"query": q})
        logger.info(f"Inserted query: {q}")

    mongo_db.close()

if __name__ == "__main__":
    main()
