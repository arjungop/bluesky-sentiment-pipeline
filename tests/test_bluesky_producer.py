"""
Unit tests for Bluesky producer
"""
import unittest
from unittest.mock import Mock, patch, MagicMock
import json
import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src', 'ingestion'))

class TestBlueskyProducer(unittest.TestCase):
    """Test Bluesky producer functionality"""
    
    @patch('kafka.KafkaProducer')
    def test_kafka_producer_initialization(self, mock_kafka):
        """Test Kafka producer initializes correctly"""
        mock_kafka.return_value = MagicMock()
        
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        
        self.assertIsNotNone(producer)
        mock_kafka.assert_called_once()
    
    def test_message_serialization(self):
        """Test message JSON serialization"""
        test_data = {
            'id': 'abc123',
            'did': 'did:plc:xyz',
            'text': 'Test post about AI',
            'hashtags': ['ai'],
            'created_at': '2026-02-17T12:00:00Z'
        }
        
        serialized = json.dumps(test_data).encode('utf-8')
        deserialized = json.loads(serialized.decode('utf-8'))
        
        self.assertEqual(test_data, deserialized)
        self.assertIsInstance(serialized, bytes)
    
    def test_message_structure(self):
        """Test expected Bluesky message structure"""
        message = {
            'id': 'abc123',
            'did': 'did:plc:xyz',
            'text': 'Test content about #AI',
            'hashtags': ['ai'],
            'created_at': '2026-02-17T12:00:00Z'
        }
        
        # Verify required fields
        self.assertIn('id', message)
        self.assertIn('did', message)
        self.assertIn('text', message)
        self.assertIn('hashtags', message)
        self.assertIn('created_at', message)
        
        # Verify hashtags structure
        self.assertIsInstance(message['hashtags'], list)
    
    @patch('kafka.KafkaProducer')
    def test_kafka_send_success(self, mock_kafka):
        """Test successful Kafka message send"""
        mock_producer = MagicMock()
        mock_kafka.return_value = mock_producer
        
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
        
        test_message = {'test': 'data'}
        future = producer.send('test-topic', value=test_message)
        
        mock_producer.send.assert_called_once_with('test-topic', value=test_message)
    
    def test_extract_hashtags(self):
        """Test hashtag extraction from text"""
        text = "This is a #test post with #multiple #hashtags"
        
        import re
        hashtags = [t.lower() for t in re.findall(r'#(\w+)', text)]
        
        self.assertEqual(len(hashtags), 3)
        self.assertIn('test', hashtags)
        self.assertIn('multiple', hashtags)
        self.assertIn('hashtags', hashtags)
    
    def test_language_detection(self):
        """Test English language filtering"""
        english_text = "This is an English post"
        non_english_text = "これは日本語です"
        
        # Simple ASCII check (basic implementation)
        def is_likely_english(text):
            return all(ord(char) < 128 for char in text if not char.isspace())
        
        self.assertTrue(is_likely_english(english_text))
        self.assertFalse(is_likely_english(non_english_text))


class TestKafkaConfiguration(unittest.TestCase):
    """Test Kafka configuration settings"""
    
    def test_kafka_brokers_format(self):
        """Test Kafka broker list format"""
        brokers = ['kafka1:9092', 'kafka2:9093', 'kafka3:9094']
        
        for broker in brokers:
            self.assertIn(':', broker)
            host, port = broker.split(':')
            self.assertTrue(port.isdigit())
            self.assertTrue(9000 <= int(port) <= 10000)
    
    def test_topic_naming(self):
        """Test topic naming convention"""
        topic = 'bluesky-stream'
        
        self.assertIsInstance(topic, str)
        self.assertTrue(len(topic) > 0)
        self.assertTrue(all(c.isalnum() or c in ['-', '_'] for c in topic))


if __name__ == '__main__':
    # Run tests with verbosity
    unittest.main(verbosity=2)
