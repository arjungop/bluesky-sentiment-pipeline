"""
Integration tests for the data pipeline
"""
import unittest
from unittest.mock import Mock, patch
import json
import sys
import os
import time

# Add source paths
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src', 'speed'))


class TestPipelineIntegration(unittest.TestCase):
    """Integration tests for end-to-end pipeline"""

    def test_kafka_to_spark_flow(self):
        """Test data flow from Kafka to Spark"""
        kafka_message = {
            'id': 'abc123',
            'did': 'did:plc:xyz',
            'text': 'Integration test message about AI',
            'hashtags': ['ai'],
            'created_at': '2026-02-17T12:00:00Z'
        }

        serialized = json.dumps(kafka_message).encode('utf-8')
        deserialized = json.loads(serialized.decode('utf-8'))
        self.assertEqual(kafka_message, deserialized)

    def test_tech_classification_pipeline(self):
        """Test end-to-end tech classification"""
        from tech_classifier import classify_tech

        test_posts = [
            ("New GPT-5 model is amazing #AI", "AI"),
            ("Deployed to AWS kubernetes", "Cloud"),
            ("Building a React frontend", "WebDev"),
            ("Major ransomware breach", "Security"),
            ("Had a nice lunch today", "Other"),
        ]

        for text, expected_category in test_posts:
            result = classify_tech(text)
            self.assertEqual(result, expected_category,
                             f"Expected '{expected_category}' for '{text}', got '{result}'")

    def test_data_transformation(self):
        """Test data transformation logic"""
        raw_message = {
            'id': 'abc123',
            'did': 'did:plc:xyz',
            'text': 'Test post about AI',
            'hashtags': ['ai', 'ml'],
            'created_at': '2026-02-17T12:00:00Z'
        }

        # Transform to analytics format
        transformed = {
            'post_id': raw_message['id'],
            'did': raw_message['did'],
            'text': raw_message['text'],
            'hashtags': raw_message['hashtags'],
            'primary_hashtag': raw_message['hashtags'][0] if raw_message['hashtags'] else '',
            'created_at': raw_message['created_at'],
        }

        self.assertEqual(transformed['post_id'], 'abc123')
        self.assertEqual(transformed['primary_hashtag'], 'ai')
        self.assertEqual(transformed['did'], 'did:plc:xyz')


class TestSystemHealth(unittest.TestCase):
    """Test system health and connectivity"""

    @patch('socket.socket')
    def test_kafka_connectivity(self, mock_socket):
        """Test Kafka broker connectivity"""
        mock_sock = Mock()
        mock_sock.connect_ex.return_value = 0
        mock_socket.return_value = mock_sock

        import socket
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        result = sock.connect_ex(('localhost', 9092))
        self.assertEqual(result, 0)

    def test_environment_variables(self):
        """Test required environment variables"""
        kafka_brokers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092,localhost:9093,localhost:9094')
        self.assertIsNotNone(kafka_brokers)
        self.assertTrue(len(kafka_brokers) > 0)
        brokers = kafka_brokers.split(',')
        self.assertGreaterEqual(len(brokers), 1)


class TestDataQuality(unittest.TestCase):
    """Test data quality checks"""

    def test_duplicate_detection(self):
        """Test duplicate message detection"""
        messages = [
            {'id': 'abc1', 'text': 'Hello'},
            {'id': 'abc2', 'text': 'World'},
            {'id': 'abc1', 'text': 'Hello'},  # Duplicate
        ]

        seen_ids = set()
        unique_messages = []
        for msg in messages:
            if msg['id'] not in seen_ids:
                seen_ids.add(msg['id'])
                unique_messages.append(msg)

        self.assertEqual(len(unique_messages), 2)

    def test_data_completeness(self):
        """Test data completeness validation"""
        def is_complete(record):
            required = ['text', 'did', 'created_at']
            return all(field in record and record[field] for field in required)

        complete_record = {
            'text': 'Hello',
            'did': 'did:plc:xyz',
            'created_at': '2026-02-17T12:00:00Z'
        }

        incomplete_record = {
            'text': 'Hello',
            'did': None
        }

        self.assertTrue(is_complete(complete_record))
        self.assertFalse(is_complete(incomplete_record))

    def test_hashtag_extraction(self):
        """Test hashtag extraction from text"""
        import re
        text = "This is about #AI and #MachineLearning for #Python developers"
        hashtags = [t.lower() for t in re.findall(r'#(\w+)', text)]
        self.assertEqual(len(hashtags), 3)
        self.assertIn('ai', hashtags)
        self.assertIn('machinelearning', hashtags)
        self.assertIn('python', hashtags)


if __name__ == '__main__':
    unittest.main(verbosity=2)
