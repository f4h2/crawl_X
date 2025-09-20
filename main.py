
# main.py
import logging
import time
from datetime import datetime

from twitter_client import create_twitter_client, crawl_tweets
from utils import send_to_kafka
from connection.mongoDB import MongoDBConnection
from config import Config

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Giới hạn số query mỗi chu kỳ
MAX_QUERIES_PER_CYCLE = 10

def process_and_send_tweets(client, query, max_tweets=10):
    """
    Xử lý và gửi tweet lên Kafka cho một query duy nhất.
    """
    tweets_data, includes, rate_limit_remaining = crawl_tweets(client, query, max_tweets)
    if not tweets_data:
        logger.warning(f"Không tìm thấy tweet nào cho query: {query}")
        return
    # if rate_limit_remaining is not None and int(rate_limit_remaining) < 10:
    #     logger.warning(f"Rate limit sắp hết ({rate_limit_remaining} yêu cầu còn lại). Chờ 15 phút.")
    #     time.sleep(900)
    #     return

    for tweet in tweets_data:
        tweet_data = {
            'id': tweet.id,
            'text': tweet.text,
            'created_at': tweet.created_at.isoformat() if tweet.created_at else None,
            'author_id': tweet.author_id,
            'lang': tweet.lang,
            'public_metrics': {
                'retweet_count': tweet.public_metrics['retweet_count'],
                'reply_count': tweet.public_metrics['reply_count'],
                'like_count': tweet.public_metrics['like_count'],
                'quote_count': tweet.public_metrics['quote_count']
            },
            'context_annotations': [dict(ann) for ann in tweet.context_annotations] if tweet.context_annotations else [],
            'conversation_id': tweet.conversation_id,
            'in_reply_to_user_id': tweet.in_reply_to_user_id,
            'geo': tweet.geo.to_dict() if tweet.geo else None,
            'possibly_sensitive': tweet.possibly_sensitive,
            'source': tweet.source,
            'referenced_tweets': []
        }

        # Thêm thông tin user
        user_map = {}
        if includes and 'users' in includes:
            for user in includes['users']:
                user_map[user.id] = user
            if tweet.author_id in user_map:
                user = user_map[tweet.author_id]
                tweet_data['author'] = {
                    'id': user.id,
                    'username': user.username,
                    'name': user.name,
                    'location': user.location,
                    'verified': user.verified,
                    'public_metrics': user.public_metrics
                }
            else:
                logger.warning(f"Không tìm thấy thông tin user cho author_id: {tweet.author_id}")

        # Thêm referenced tweets
        ref_map = {}
        if tweet.referenced_tweets and includes and 'tweets' in includes:
            for ref_tweet in includes['tweets']:
                ref_map[ref_tweet.id] = ref_tweet
                for ref in tweet.referenced_tweets:
                    if ref.id == ref_tweet.id:
                        tweet_data['referenced_tweets'].append({
                            'id': ref_tweet.id,
                            'text': ref_tweet.text,
                            'author_id': ref_tweet.author_id,
                            'type': ref.type
                        })

        # Thêm geo place
        if includes and 'places' in includes and tweet.geo:
            for place in includes['places']:
                if tweet.geo and tweet.geo['place_id'] == place.id:
                    tweet_data['place'] = {
                        'id': place.id,
                        'full_name': place.full_name,
                        'country': place.country
                    }
                    break

        # Xử lý media cho tweet chính
        media_map = {}
        if includes and 'media' in includes:
            for m in includes['media']:
                media_map[m.media_key] = m

        media_urls = []
        if hasattr(tweet, 'attachments') and tweet.attachments and 'media_keys' in tweet.attachments:
            for key in tweet.attachments['media_keys']:
                if key in media_map:
                    media_obj = media_map[key]
                    if media_obj.type == 'photo':
                        media_urls.append(media_obj.url)
                    elif media_obj.type in ['video', 'animated_gif']:
                        media_urls.append(media_obj.preview_image_url)

        # Dữ liệu tweet chính gửi lên Kafka
        data_sen_to_kafka = {
            'source': 'forum',
            'docType': 'forum',
            'type': 'forum',
            'userId': tweet_data['author']['id'] if 'author' in tweet_data else '',
            'userName': tweet_data['author']['username'] if 'author' in tweet_data else '',
            'sourceId': 'x.com',
            'sourceName': 'x.com',
            'collectDate': datetime.utcnow().isoformat() + 'Z',
            'createDate': tweet_data['created_at'],
            'postLink': f"https://twitter.com/{tweet_data['author']['username']}/status/{tweet_data['id']}" if 'author' in tweet_data else '',
            'domain': 'x.com',
            'pictures': media_urls,
            'title': '',
            'description': '',
            'tags': tweet_data['context_annotations'],
            'content': tweet_data['text'],
            'logoLink': '',
            'categories': [],
            'link': '',
            'numLikes': tweet_data['public_metrics']['like_count'],
            'numDislikes': 0,
            'numComments': tweet_data['public_metrics']['reply_count'],
            'numShares': tweet_data['public_metrics']['retweet_count'],
            'numViews': 626,  # Giá trị cố định, cần kiểm tra lại
            'reactions': {},
            'docId': str(tweet_data['id']),
            'postId': '',
            'fromCrawler': ''
        }

        # Gửi tweet chính lên Kafka
        logging.info(f"---------- data_sen_to_kafka : {data_sen_to_kafka} ")
        send_to_kafka(Config.KAFKA_TOPIC, data_sen_to_kafka, key=f'tweet_{tweet.id}')

        # Xử lý comment (chỉ lấy reply)
        for ref in tweet_data['referenced_tweets']:
            if ref['type'] == 'replied_to':
                ref_tweet = ref_map.get(ref['id'])
                if ref_tweet:
                    ref_author = user_map.get(ref_tweet.author_id)
                    # Xử lý media cho comment
                    ref_media_urls = []
                    # if hasattr(ref_tweet, 'attachments') and 'media_keys' in ref_tweet.attachments:
                    if hasattr(ref_tweet,'attachments') and ref_tweet.attachments is not None and 'media_keys' in ref_tweet.attachments:
                        for key in ref_tweet.attachments['media_keys']:
                            if key in media_map:
                                media_obj = media_map[key]
                                if media_obj.type == 'photo':
                                    ref_media_urls.append(media_obj.url)
                                elif media_obj.type in ['video', 'animated_gif']:
                                    ref_media_urls.append(media_obj.preview_image_url)

                    ref_data = {
                        'id': ref_tweet.id,
                        'text': ref_tweet.text,
                        'like': ref_tweet.public_metrics['like_count'],
                        'numComments': ref_tweet.public_metrics['reply_count'],
                        'numShares': ref_tweet.public_metrics['retweet_count'],
                        'createDate': ref_tweet.created_at.isoformat() if ref_tweet.created_at else '',
                        'author': {
                            'id': ref_tweet.author_id,
                            'username': ref_author.username if ref_author else '',
                            'name': ref_author.name if ref_author else ''
                        }
                    }

                    ref_tweet_to_kafka = {
                        'source': 'forum',
                        'docType': 'forum',
                        'type': 'forum',
                        'userId': ref_data['author']['id'],
                        'userName': ref_data['author']['username'],
                        'sourceId': 'x.com',
                        'sourceName': 'x.com',
                        'collectDate': datetime.utcnow().isoformat() + 'Z',
                        'createDate': ref_data['createDate'],
                        'postLink': f"https://twitter.com/{ref_data['author']['username']}/status/{ref_data['id']}" if ref_data['author']['username'] else '',
                        'domain': 'x.com',
                        'pictures': ref_media_urls,
                        'title': '',
                        'description': '',
                        'tags': tweet_data['context_annotations'],
                        'content': ref_data['text'],
                        'logoLink': '',
                        'categories': [],
                        'link': '',
                        'numLikes': ref_data['like'],
                        'numDislikes': 0,
                        'numComments': ref_data['numComments'],
                        'numShares': ref_data['numShares'],
                        'numViews': 0,
                        'reactions': {},
                        'docId': str(ref_data['id']),
                        'postId': str(tweet_data['id']),
                        'fromCrawler': ''
                    }

                    # Gửi comment lên Kafka topic riêng
                    send_to_kafka(f"{Config.KAFKA_TOPIC}_comments", ref_tweet_to_kafka, key=f'comment_{ref_tweet.id}')
                    logger.info(f"Đã gửi comment {ref_tweet.id} lên Kafka")

    logger.info(f"Hoàn thành xử lý và đẩy {len(tweets_data)} tweet từ query: {query}")

def countdown_sleep(total_seconds, step=60):
    for remaining in range(total_seconds, 0, -step):
        logger.info(f"⏳ Còn {remaining} giây trước khi tiếp tục...")
        time.sleep(step)

def main_loop():
    """
    Vòng lặp chính để xử lý từng query và sleep 16 phút giữa các query.
    Khi hết query, bắt đầu lại vòng lặp mới.
    """
    twitter_client = create_twitter_client(
        Config.API_KEY,
        Config.API_KEY_SECRET,
        Config.ACCESS_TOKEN,
        Config.ACCESS_TOKEN_SECRET,
        Config.BEARER_TOKEN,
    )
    if not twitter_client:
        logger.error("Không thể tạo Twitter client. Thoát chương trình.")
        return

    while True:
        mongo_db = MongoDBConnection()
        client = mongo_db.get_client()

        # Lấy collection "query" trong database "twitter_db"
        collection = client["twitter_db"]["query"]
        pending_queries = [doc["query"] for doc in collection.find()]
        logger.info(f"Tìm thấy {len(pending_queries)} query để xử lý.")

        mongo_db.close()

        if not pending_queries:
            logger.info("Không có query nào để xử lý. Chờ 16 phút trước khi kiểm tra lại.")
            countdown_sleep(960)
            continue

        # Xử lý từng query, giới hạn số query mỗi chu kỳ
        for query in pending_queries:
            logger.info(f"Đang xử lý query: {query}")
            process_and_send_tweets(twitter_client, query, max_tweets=10)
            logger.info(f"Hoàn thành query '{query}'. Chờ 16 phút cho query tiếp theo...")
            countdown_sleep(960)

        logger.info("Đã xử lý hết query trong chu kỳ. Chờ 16 phút để bắt đầu lại.")
        countdown_sleep(960)

if __name__ == "__main__":
    logger.info("Bắt đầu chương trình. Vòng lặp sẽ chạy liên tục với mỗi query cách nhau 16 phút.")
    main_loop()