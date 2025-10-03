"""
Integration tests for the request handler
"""
import os
from unittest.mock import Mock, patch
import pytest

# Set environment variables before importing
os.environ['DYNAMODB_TABLE_NAME'] = 'test-async-job-tokens'
os.environ['SQS_QUEUE_URL'] = 'https://sqs.us-east-1.amazonaws.com/123456789012/test-queue'
os.environ['AWS_REGION'] = 'us-east-1'

from async_external_api_handler.request_handler_core import RequestHandlerCore


class TestIntegration:
    """Integration tests for request handler functionality"""

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    @patch('async_external_api_handler.request_handler_core.SQSMessageHandler')
    def test_end_to_end_job_creation(self, mock_sqs_class, mock_dynamodb_class):
        """Test end-to-end job creation flow"""
        # Mock the operations
        mock_dynamodb_ops = Mock()
        mock_sqs_handler = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        mock_sqs_class.return_value = mock_sqs_handler
        
        mock_dynamodb_ops.store_job_token.return_value = True
        mock_sqs_handler.send_job_request.return_value = True
        
        # Create handler
        handler = RequestHandlerCore("test-table", "test-queue")
        
        # Test data
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test", "number": 123},
            "callback_url": "https://myapp.com/callback",
            "timeout_seconds": 3600,
            "metadata": {"user_id": "123", "priority": "high"}
        }
        
        # Execute job creation
        result = handler.create_job(request_data)
        
        # Verify result structure
        assert "job_id" in result
        assert result["status"] == "pending"
        assert result["message"] == "Job created successfully"
        assert "created_at" in result
        
        # Verify operations were called correctly
        mock_dynamodb_ops.store_job_token.assert_called_once()
        mock_sqs_handler.send_job_request.assert_called_once()
        
        # Verify the stored data
        store_call = mock_dynamodb_ops.store_job_token.call_args
        assert store_call[1]['job_id'] == result["job_id"]
        assert str(store_call[1]['request_payload'].external_api_url) == "https://api.example.com/process"
        assert store_call[1]['request_payload'].payload == {"data": "test", "number": 123}
        
        # Verify SQS message
        sqs_call = mock_sqs_handler.send_job_request.call_args
        assert sqs_call[0][1] == result["job_id"]  # job_id parameter
        assert str(sqs_call[0][0].external_api_url) == "https://api.example.com/process"

    def test_job_request_validation_comprehensive(self):
        """Test comprehensive job request validation"""
        handler = RequestHandlerCore("test-table")
        
        # Test various invalid requests
        invalid_requests = [
            # Missing required fields
            {
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "test"}
                # Missing callback_url
            },
            # Invalid URL format
            {
                "external_api_url": "not-a-url",
                "payload": {"data": "test"},
                "callback_url": "https://myapp.com/callback"
            },
            # Empty payload
            {
                "external_api_url": "https://api.example.com/process",
                "payload": {},
                "callback_url": "https://myapp.com/callback"
            },
            # Invalid timeout (too small)
            {
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "test"},
                "callback_url": "https://myapp.com/callback",
                "timeout_seconds": 30
            },
            # Invalid timeout (too large)
            {
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "test"},
                "callback_url": "https://myapp.com/callback",
                "timeout_seconds": 700000
            }
        ]
        
        for invalid_request in invalid_requests:
            with pytest.raises(ValueError):
                handler.create_job(invalid_request)

    def test_environment_validation_comprehensive(self):
        """Test comprehensive environment validation"""
        handler = RequestHandlerCore("test-table")
        
        # Test with all required variables present
        valid_env = {
            "DYNAMODB_TABLE_NAME": "test-table",
            "AWS_REGION": "us-east-1",
            "SQS_QUEUE_URL": "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue"
        }
        
        # Should not raise exception
        handler.validate_environment(valid_env)
        
        # Test with missing variables
        invalid_envs = [
            {
                "DYNAMODB_TABLE_NAME": "",
                "AWS_REGION": "us-east-1"
            },
            {
                "DYNAMODB_TABLE_NAME": "test-table",
                "AWS_REGION": None
            },
            {
                "REQUIRED_VAR": None,
                "ANOTHER_VAR": ""
            }
        ]
        
        for invalid_env in invalid_envs:
            with pytest.raises(RuntimeError, match="Missing required environment variables"):
                handler.validate_environment(invalid_env)


if __name__ == "__main__":
    pytest.main([__file__])