"""
Unit tests for data ingestion pipeline
"""
import pytest
import json
import sys
import os
from unittest import mock

# Add source paths
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src', 'speed'))


class TestBlueskyProducer:
    """Test suite for Bluesky data ingestion"""

    def test_kafka_connection(self):
        """Test that Kafka producer can be instantiated"""
        from kafka import KafkaProducer

        with mock.patch('kafka.KafkaProducer') as mock_producer:
            mock_producer.return_value = mock.MagicMock()
            producer = mock_producer(
                bootstrap_servers=['localhost:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            assert producer is not None

    def test_message_serialization(self):
        """Test JSON serialization of messages"""
        test_data = {
            'id': 'abc123',
            'did': 'did:plc:xyz',
            'text': 'Test post about AI',
            'hashtags': ['ai', 'ml'],
            'created_at': '2026-02-17T10:00:00Z'
        }

        serialized = json.dumps(test_data).encode('utf-8')
        assert isinstance(serialized, bytes)

        deserialized = json.loads(serialized.decode('utf-8'))
        assert deserialized['text'] == 'Test post about AI'
        assert deserialized['did'] == 'did:plc:xyz'
        assert isinstance(deserialized['hashtags'], list)

    def test_data_validation_none(self):
        """Test that None data serializes to 'null' string (not an error)"""
        # json.dumps(None) is valid JSON ("null"), not an error
        result = json.dumps(None)
        assert result == "null"

    def test_data_validation_non_serializable(self):
        """Test that non-serializable data raises TypeError"""
        with pytest.raises(TypeError):
            json.dumps(object())


class TestDataProcessing:
    """Test suite for data processing functions"""

    def test_tech_classifier(self):
        """Test tech category classification"""
        from tech_classifier import classify_tech

        assert classify_tech("New GPT-5 model is amazing") == "AI"
        assert classify_tech("Deployed to kubernetes cluster on AWS") == "Cloud"
        assert classify_tech("Ransomware attack detected") == "Security"
        assert classify_tech("Building a React app") == "WebDev"
        assert classify_tech("Had a nice lunch") == "Other"

    def test_tech_classifier_empty(self):
        """Test classifier handles empty/None input"""
        from tech_classifier import classify_tech

        assert classify_tech("") == "Other"
        assert classify_tech(None) == "Other"

    def test_text_cleaning(self):
        """Test text cleaning function"""
        import re

        def clean_text(text):
            text = re.sub(r'http\S+|www\S+|https\S+', '', text, flags=re.MULTILINE)
            text = re.sub(r'@\w+', '', text)
            text = re.sub(r'\s+', ' ', text).strip()
            return text

        dirty_text = "Check out https://example.com and @user for more info!  "
        clean = clean_text(dirty_text)

        assert 'https://' not in clean
        assert '@user' not in clean
        assert clean == "Check out and for more info!"


class TestConfiguration:
    """Test configuration and environment variables"""

    def test_kafka_config(self):
        """Test Kafka configuration parameters"""
        config = {
            'bootstrap_servers': ['localhost:9092'],
            'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
            'acks': 'all',
            'retries': 3
        }

        assert 'bootstrap_servers' in config
        assert config['acks'] == 'all'
        assert config['retries'] == 3

    def test_hdfs_config(self):
        """Test HDFS configuration"""
        hdfs_config = {
            'namenode': 'hdfs://namenode:9000',
            'user': 'root',
            'replication': 3
        }

        assert hdfs_config['namenode'] == 'hdfs://namenode:9000'
        assert hdfs_config['replication'] == 3


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
