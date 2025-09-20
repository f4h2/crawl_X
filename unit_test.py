# unit_test.py (đã sửa)
import unittest
from unittest.mock import Mock, patch, MagicMock, ANY, call
from datetime import datetime
import tweepy
from kafka.errors import KafkaError
from utils import send_to_kafka
from twitter_client import create_twitter_client, crawl_tweets
from main import process_and_send_tweets, countdown_sleep
from config import Config

class TestUtils(unittest.TestCase):
    """Test cho utils.py"""

    @patch('utils.KafkaConnection')
    @patch('utils.logger')
    def test_send_to_kafka_success(self, mock_logger, mock_kafka):
        # Mock producer và future
        mock_producer = Mock()
        mock_future = Mock()
        mock_future.get.return_value = Mock(partition=0)
        mock_producer.send.return_value = mock_future
        mock_kafka.return_value.get_producer.return_value = mock_producer

        # Gọi hàm
        result = send_to_kafka('test_topic', 'test_value', key='test_key')

        # Kiểm tra
        mock_kafka.assert_called_once()
        mock_producer.send.assert_called_once_with(
            'test_topic',
            value='test_value',
            key=b'test_key'
        )
        mock_future.get.assert_called_once_with(timeout=10)
        mock_producer.flush.assert_called_once()
        mock_logger.info.assert_called_once()
        self.assertTrue(result)

    @patch('utils.KafkaConnection')
    @patch('utils.logger')
    def test_send_to_kafka_error(self, mock_logger, mock_kafka):
        # Mock get_producer để raise KafkaError cụ thể
        mock_kafka.return_value.get_producer.side_effect = KafkaError('Kafka error')

        # Gọi hàm
        result = send_to_kafka('test_topic', 'test_value')

        # Kiểm tra
        mock_logger.error.assert_called_once()
        self.assertFalse(result)

class TestTwitterClient(unittest.TestCase):
    """Test cho twitter_client.py"""

    @patch('twitter_client.tweepy.Client')
    @patch('twitter_client.logger')
    def test_create_twitter_client_success(self, mock_logger, mock_client_class):
        # Mock client và get_me
        mock_client = Mock()
        mock_me = Mock()
        mock_me.data = Mock(username='test_user')
        mock_client.get_me.return_value = mock_me
        mock_client_class.return_value = mock_client

        # Gọi hàm
        result = create_twitter_client('key', 'secret', 'token', 'token_secret', 'bearer')

        # Kiểm tra
        mock_client_class.assert_called_once_with(
            bearer_token='bearer',
            consumer_key='key',
            consumer_secret='secret',
            access_token='token',
            access_token_secret='token_secret',
            wait_on_rate_limit=True
        )
        mock_client.get_me.assert_called_once()
        mock_logger.info.assert_called_once_with('Auth thành công. Username: test_user')
        self.assertEqual(result, mock_client)

    @patch('twitter_client.tweepy.Client')
    @patch('twitter_client.logger')
    def test_create_twitter_client_fail(self, mock_logger, mock_client_class):
        # Mock lỗi auth
        mock_client = Mock()
        mock_me = Mock()
        mock_me.data = None
        mock_client.get_me.return_value = mock_me
        mock_client_class.return_value = mock_client

        # Gọi hàm
        result = create_twitter_client('key', 'secret', 'token', 'token_secret', 'bearer')

        # Kiểm tra
        mock_logger.error.assert_called_once()
        self.assertIsNone(result)

    @patch('twitter_client.logger')
    def test_crawl_tweets_success(self, mock_logger):
        # Mock client và search_recent_tweets trực tiếp trên instance
        mock_client = Mock()
        mock_response = Mock()
        mock_tweet = Mock()
        mock_tweet.id = 123
        mock_tweet.text = 'test tweet'
        mock_response.data = [mock_tweet]
        mock_response.includes = {'users': [], 'tweets': [], 'places': [], 'media': []}
        mock_response.meta = {'x-rate-limit-remaining': 50, 'x-rate-limit-reset': 1234567890}
        mock_client.search_recent_tweets.return_value = mock_response

        # Gọi hàm
        result_data, result_includes, result_rate = crawl_tweets(mock_client, 'test_query', max_tweets=5)

        # Kiểm tra
        mock_client.search_recent_tweets.assert_called_once_with(
            query='test_query',
            max_results=5,
            expansions=ANY,
            tweet_fields=ANY,
            user_fields=['username', 'name', 'location', 'verified', 'public_metrics'],
            place_fields=['full_name', 'country', 'geo'],
            media_fields=['url', 'preview_image_url']
        )
        mock_logger.info.assert_called_once_with('Rate limit remaining: 50, Reset at: 1234567890')
        self.assertEqual(result_data, [mock_tweet])
        self.assertEqual(result_includes, {'users': [], 'tweets': [], 'places': [], 'media': []})
        self.assertEqual(result_rate, 50)

    @patch('twitter_client.logger')
    def test_crawl_tweets_no_data(self, mock_logger):
        # Mock client và response không có data
        mock_client = Mock()
        mock_response = Mock()
        mock_response.data = None
        mock_client.search_recent_tweets.return_value = mock_response

        # Gọi hàm
        result_data, result_includes, result_rate = crawl_tweets(mock_client, 'test_query')

        # Kiểm tra
        mock_logger.warning.assert_called_once_with('Không tìm thấy tweet nào cho query: test_query')
        self.assertIsNone(result_data)
        self.assertIsNone(result_includes)
        self.assertIsNone(result_rate)

    @patch('twitter_client.time')
    @patch('twitter_client.logger')
    def test_crawl_tweets_rate_limit(self, mock_logger, mock_time):
        # Mock client và side_effect với TooManyRequests
        mock_client = Mock()
        mock_response = Mock()
        mock_response.json.return_value = {"errors": []}  # Mock JSON response hợp lệ
        mock_response.status_code = 429
        mock_response.reason = "Too Many Requests"
        mock_client.search_recent_tweets.side_effect = tweepy.TooManyRequests(response=mock_response)
        mock_time.sleep = Mock()

        # Gọi hàm
        result_data, result_includes, result_rate = crawl_tweets(mock_client, 'test_query')

        # Kiểm tra
        mock_logger.error.assert_called_once_with('Rate limit exceeded. Đợi 15 phút.')
        mock_time.sleep.assert_called_once_with(900)
        self.assertIsNone(result_data)
        self.assertIsNone(result_includes)
        self.assertIsNone(result_rate)

class TestMain(unittest.TestCase):
    """Test cho main.py"""

    @patch('main.crawl_tweets')
    @patch('main.send_to_kafka')
    @patch('main.logger')
    def test_process_and_send_tweets_no_tweets(self, mock_logger, mock_send, mock_crawl):
        # Mock no tweets
        mock_crawl.return_value = None, None, None

        # Mock client
        mock_client = Mock()

        # Gọi hàm
        process_and_send_tweets(mock_client, 'test_query', max_tweets=5)

        # Kiểm tra
        mock_crawl.assert_called_once_with(mock_client, 'test_query', 5)
        mock_logger.warning.assert_called_once_with('Không tìm thấy tweet nào cho query: test_query')
        mock_send.assert_not_called()

    @patch('main.Config.KAFKA_TOPIC', 'test_kafka_topic')  # Mock Config
    @patch('main.crawl_tweets')
    @patch('main.send_to_kafka')
    @patch('main.logger')
    def test_process_and_send_tweets_with_tweet(self, mock_logger, mock_send, mock_crawl):
        # Mock tweets data
        mock_tweet = MagicMock()
        mock_tweet.id = 123
        mock_tweet.text = 'test'
        mock_tweet.created_at = datetime.now()
        mock_tweet.author_id = 456
        mock_tweet.lang = 'en'
        mock_tweet.public_metrics = {'retweet_count': 1, 'reply_count': 2, 'like_count': 3, 'quote_count': 4}
        mock_tweet.context_annotations = []
        mock_tweet.conversation_id = None
        mock_tweet.in_reply_to_user_id = None
        mock_tweet.geo = None
        mock_tweet.possibly_sensitive = False
        mock_tweet.source = 'test_source'
        mock_tweet.referenced_tweets = []
        mock_tweet.attachments = None

        mock_user = MagicMock()
        mock_user.id = 456
        mock_user.username = 'test_user'
        mock_user.name = 'Test User'
        mock_user.location = 'Test Loc'
        mock_user.verified = True
        mock_user.public_metrics = {'followers_count': 100}

        mock_includes = MagicMock()
        mock_includes.users = [mock_user]
        mock_includes.tweets = []
        mock_includes.places = []
        mock_includes.media = []

        mock_crawl.return_value = [mock_tweet], mock_includes, 50

        # Mock client
        mock_client = Mock()

        # Gọi hàm
        process_and_send_tweets(mock_client, 'test_query', max_tweets=1)

        # Kiểm tra
        mock_crawl.assert_called_once_with(mock_client, 'test_query', 1)
        mock_logger.info.assert_called()  # Có nhiều info log
        mock_send.assert_called_once()  # Gửi tweet chính
        mock_send.assert_called_with('test_kafka_topic', ANY, key='tweet_123')

    @patch('main.time')
    @patch('main.logger')
    def test_countdown_sleep(self, mock_logger, mock_time):
        # Mock sleep
        mock_time.sleep = Mock()

        # Gọi hàm với total_seconds=120, step=60 (gọi 2 lần)
        countdown_sleep(120, step=60)

        # Kiểm tra gọi 2 lần với 60
        mock_time.sleep.assert_has_calls([call(60), call(60)])
        mock_logger.info.assert_has_calls([call('⏳ Còn 120 giây trước khi tiếp tục...'), call('⏳ Còn 60 giây trước khi tiếp tục...')])

if __name__ == '__main__':
    unittest.main(verbosity=2)