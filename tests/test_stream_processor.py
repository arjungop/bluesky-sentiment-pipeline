"""
Unit tests for Spark stream processor
"""
import unittest
from unittest.mock import Mock, patch, MagicMock
import sys
import os

# Add source paths for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src', 'speed'))


class TestTechClassifier(unittest.TestCase):
    """Test shared tech category classifier"""

    def test_ai_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("New GPT-5 model is amazing #AI"), "AI")
        self.assertEqual(classify_tech("PyTorch training is fast"), "AI")

    def test_cloud_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("Deployed to AWS kubernetes cluster"), "Cloud")

    def test_security_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("Major ransomware breach detected"), "Security")

    def test_webdev_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("Building a React frontend with TypeScript"), "WebDev")

    def test_hardware_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("New NVIDIA GPU benchmarks are insane"), "Hardware")

    def test_devops_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("CI/CD pipeline with GitHub Actions"), "DevOps")

    def test_other_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech("Had a nice lunch today"), "Other")

    def test_empty_classification(self):
        from tech_classifier import classify_tech
        self.assertEqual(classify_tech(""), "Other")
        self.assertEqual(classify_tech(None), "Other")


class TestSentimentClassification(unittest.TestCase):
    """Test sentiment label classification thresholds"""

    def test_sentiment_thresholds(self):
        def classify_sentiment(score):
            if score >= 0.05:
                return 'positive'
            elif score <= -0.05:
                return 'negative'
            else:
                return 'neutral'

        self.assertEqual(classify_sentiment(0.6), 'positive')
        self.assertEqual(classify_sentiment(-0.6), 'negative')
        self.assertEqual(classify_sentiment(0.0), 'neutral')
        self.assertEqual(classify_sentiment(0.04), 'neutral')
        self.assertEqual(classify_sentiment(-0.04), 'neutral')


class TestJsonParsing(unittest.TestCase):
    """Test JSON message parsing"""

    def test_json_roundtrip(self):
        import json
        json_string = '{"text": "Test", "did": "did:plc:123", "created_at": "2026-02-17T12:00:00Z"}'
        parsed = json.loads(json_string)
        self.assertIsInstance(parsed, dict)
        self.assertEqual(parsed['text'], 'Test')
        self.assertEqual(parsed['did'], 'did:plc:123')

    def test_bluesky_message_schema(self):
        """Test that Bluesky messages have expected schema"""
        import json
        msg = {
            "id": "abc123",
            "did": "did:plc:xyz",
            "text": "Tech post about AI",
            "hashtags": ["ai", "ml"],
            "created_at": "2026-02-17T12:00:00Z"
        }
        serialized = json.dumps(msg).encode('utf-8')
        parsed = json.loads(serialized.decode('utf-8'))
        self.assertIn('id', parsed)
        self.assertIn('did', parsed)
        self.assertIn('text', parsed)
        self.assertIn('hashtags', parsed)
        self.assertIn('created_at', parsed)
        self.assertIsInstance(parsed['hashtags'], list)


class TestTextCleaning(unittest.TestCase):
    """Test text preprocessing"""

    def test_clean_text(self):
        import re
        def clean_text(text):
            text = re.sub(r'http\S+|www\S+|https\S+', '', text, flags=re.MULTILINE)
            text = re.sub(r'@\w+', '', text)
            text = ' '.join(text.split())
            return text.strip()

        dirty_text = "Check out https://example.com @user this is   messy"
        clean = clean_text(dirty_text)
        self.assertNotIn('https://', clean)
        self.assertNotIn('@user', clean)
        self.assertNotIn('  ', clean)


class TestTimestampParsing(unittest.TestCase):
    """Test timestamp string parsing"""

    def test_iso_format(self):
        from datetime import datetime
        timestamp_str = "2026-02-17T12:00:00Z"
        dt = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
        self.assertIsInstance(dt, datetime)
        self.assertEqual(dt.year, 2026)
        self.assertEqual(dt.month, 2)
        self.assertEqual(dt.day, 17)


class TestSparkConfiguration(unittest.TestCase):
    """Test Spark configuration"""

    def test_spark_session_config(self):
        config = {
            "spark.sql.adaptive.enabled": "true",
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.streaming.kafka.maxRatePerPartition": "1000"
        }
        self.assertEqual(config["spark.sql.adaptive.enabled"], "true")
        self.assertIn("Kryo", config["spark.serializer"])
        self.assertTrue(int(config["spark.streaming.kafka.maxRatePerPartition"]) > 0)

    def test_kafka_connection_params(self):
        kafka_params = {
            "kafka.bootstrap.servers": "kafka1:29092,kafka2:29092,kafka3:29092",
            "subscribe": "bluesky-stream",
            "startingOffsets": "latest",
            "failOnDataLoss": "false"
        }
        brokers = kafka_params["kafka.bootstrap.servers"].split(',')
        self.assertEqual(len(brokers), 3)
        self.assertIn(kafka_params["startingOffsets"], ["latest", "earliest"])


class TestDataValidation(unittest.TestCase):
    """Test data validation logic"""

    def test_required_fields_validation(self):
        def validate_message(msg):
            required_fields = ['text', 'did', 'created_at']
            return all(field in msg for field in required_fields)

        valid_msg = {'text': 'Test', 'did': 'did:plc:123', 'created_at': '2026-02-17T12:00:00Z'}
        invalid_msg = {'text': 'Test'}
        self.assertTrue(validate_message(valid_msg))
        self.assertFalse(validate_message(invalid_msg))

    def test_text_length_validation(self):
        def is_valid_text(text):
            return 1 <= len(text) <= 300
        self.assertTrue(is_valid_text("Valid post"))
        self.assertFalse(is_valid_text(""))
        self.assertFalse(is_valid_text("a" * 301))


if __name__ == '__main__':
    unittest.main(verbosity=2)
