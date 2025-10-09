# twitter_client.py
import time
import tweepy
import logging

logger = logging.getLogger(__name__)

def create_twitter_client(api_key, api_key_secret, access_token, access_token_secret, bearer_token):
    """
    Tạo client Tweepy cho Twitter API v2.
    """
    try:
        client = tweepy.Client(
            bearer_token=bearer_token,
            consumer_key=api_key,
            consumer_secret=api_key_secret,
            access_token=access_token,
            access_token_secret=access_token_secret,
            wait_on_rate_limit=True
        )
        print(f" ============ client: {client}")
        me = client.get_me()                    # 25 request/24h
        if me.data:
            print(f" ============ me.data: {me.data}")
            logger.info(f"Auth thành công. Username: {me.data.username}")
            return client
        else:
            raise Exception("Auth thất bại!")
        # return client
    except Exception as e:
        logger.error(f"Lỗi tạo Twitter client: {e}")
        return None

def crawl_tweets(client, query, max_tweets=100, expansions=None, tweet_fields=None):
    """
    Crawl tweet từ Twitter, trả về thêm thông tin rate limit.
    """
    if expansions is None:
        expansions = ['author_id', 'referenced_tweets.id', 'in_reply_to_user_id', 'geo.place_id', 'attachments.media_keys']
    if tweet_fields is None:
        tweet_fields = [
            'created_at',
            'author_id',
            'public_metrics',
            'context_annotations',
            'conversation_id',
            'in_reply_to_user_id',
            'referenced_tweets',
            'geo',
            'lang',
            'possibly_sensitive',
            'source',
            'attachments'  # Thay 'attachments.media_keys' bằng 'attachments'
        ]

    try:
        # 10 request/24h
        tweets_response = client.search_recent_tweets(
            query=query,
            max_results=min(max_tweets, 100),
            expansions=expansions,
            tweet_fields=tweet_fields,
            user_fields=['username', 'name', 'location', 'verified', 'public_metrics'],
            place_fields=['full_name', 'country', 'geo'],
            media_fields=['url', 'preview_image_url']
        )

        if not tweets_response.data:
            logger.warning(f"Không tìm thấy tweet nào cho query: {query}")
            return None, None, None

        # Lấy thông tin rate limit từ header
        rate_limit_remaining = tweets_response.meta.get('x-rate-limit-remaining', 0)
        rate_limit_reset = tweets_response.meta.get('x-rate-limit-reset', 0)
        logger.info(f"Rate limit remaining: {rate_limit_remaining}, Reset at: {rate_limit_reset}")

        return tweets_response.data, tweets_response.includes, rate_limit_remaining
    except tweepy.TooManyRequests:
        logger.error("Rate limit exceeded. Đợi 15 phút.")
        time.sleep(900)
        return None, None, None
    except Exception as e:
        logger.error(f"Lỗi crawl tweet: {e}")
        return None, None, None