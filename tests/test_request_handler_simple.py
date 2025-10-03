"""
Simplified unit tests for request handler Lambda function
"""
import json
import os
import uuid
from datetime import datetime, timezone
from unittest.mock import Mock, patch
import pytest

# Set environment variables before importing the module
os.environ['DYNAMODB_TABLE_NAME'] = 'test-async-job-tokens'
os.environ['SQS_QUEUE_URL'] = 'https://sqs.us-east-1.amazonaws.com/123456789012/test-queue'
os.environ['AWS_REGION'] = 'us-east-1'

from async_external_api_handler.models.job_request import JobRequest
from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum


class TestJobRequestValidation:
    """Test cases for job request validation"""

    def test_valid_job_request(self):
        """Test valid job request creation"""
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test", "number": 123},
            "callback_url": "https://myapp.com/callback",
            "timeout_seconds": 3600,
            "metadata": {"user_id": "123", "priority": "high"}
        }
        
        job_request = JobRequest(**request_data)
        
        assert str(job_request.external_api_url) == "https://api.example.com/process"
        assert job_request.payload == {"data": "test", "number": 123}
        assert str(job_request.callback_url) == "https://myapp.com/callback"
        assert job_request.timeout_seconds == 3600
        assert job_request.metadata == {"user_id": "123", "priority": "high"}

    def test_job_request_with_defaults(self):
        """Test job request with default values"""
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback"
        }
        
        job_request = JobRequest(**request_data)
        
        assert job_request.timeout_seconds == 86400  # Default 24 hours
        assert job_request.metadata is None

    def test_job_request_invalid_url(self):
        """Test job request with invalid URL"""
        request_data = {
            "external_api_url": "invalid-url",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback"
        }
        
        with pytest.raises(ValueError):
            JobRequest(**request_data)

    def test_job_request_empty_payload(self):
        """Test job request with empty payload"""
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {},
            "callback_url": "https://myapp.com/callback"
        }
        
        with pytest.raises(ValueError, match="Payload cannot be empty"):
            JobRequest(**request_data)

    def test_job_request_invalid_timeout(self):
        """Test job request with invalid timeout values"""
        base_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback"
        }
        
        # Test timeout too small
        with pytest.raises(ValueError):
            JobRequest(**{**base_request, "timeout_seconds": 30})  # Less than 60
        
        # Test timeout too large
        with pytest.raises(ValueError):
            JobRequest(**{**base_request, "timeout_seconds": 700000})  # More than 604800


class TestRequestHandlerCore:
    """Test core request handler functionality"""

    @patch('async_external_api_handler.request_handler.get_dynamodb_ops')
    @patch('async_external_api_handler.request_handler.get_sqs_handler')
    def test_create_job_logic(self, mock_get_sqs_handler, mock_get_dynamodb_ops):
        """Test the core job creation logic"""
        from async_external_api_handler.request_handler import create_job, app
        
        # Mock the operations
        mock_dynamodb_ops = Mock()
        mock_sqs_handler = Mock()
        mock_get_dynamodb_ops.return_value = mock_dynamodb_ops
        mock_get_sqs_handler.return_value = mock_sqs_handler
        
        mock_dynamodb_ops.store_job_token.return_value = True
        mock_sqs_handler.send_job_request.return_value = True
        
        # Mock the current event
        mock_event = Mock()
        mock_event.json_body = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback",
            "timeout_seconds": 3600
        }
        app.current_event = mock_event
        
        # Execute the function
        result = create_job()
        
        # Verify the result
        assert "job_id" in result
        assert result["status"] == "pending"
        assert result["message"] == "Job created successfully"
        
        # Verify mocks were called
        mock_dynamodb_ops.store_job_token.assert_called_once()
        mock_sqs_handler.send_job_request.assert_called_once()

    @patch('async_external_api_handler.request_handler.get_dynamodb_ops')
    def test_get_job_status_logic(self, mock_get_dynamodb_ops):
        """Test the core job status retrieval logic"""
        from async_external_api_handler.request_handler import get_job_status
        
        job_id = str(uuid.uuid4())
        
        # Mock the operations
        mock_dynamodb_ops = Mock()
        mock_get_dynamodb_ops.return_value = mock_dynamodb_ops
        
        # Mock job status
        mock_job_status = JobStatus(
            job_id=job_id,
            status=JobStatusEnum.COMPLETED,
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
            result={"output": "success"}
        )
        mock_dynamodb_ops.get_job_status.return_value = mock_job_status
        
        # Execute the function
        result = get_job_status(job_id)
        
        # Verify the result
        assert result["job_id"] == job_id
        assert result["status"] == "completed"
        assert result["result"] == {"output": "success"}
        assert "created_at" in result
        assert "updated_at" in result
        
        # Verify mock was called
        mock_dynamodb_ops.get_job_status.assert_called_once_with(job_id)

    def test_validate_environment_success(self):
        """Test successful environment validation"""
        from async_external_api_handler.request_handler import validate_environment
        
        # Should not raise any exception with current environment
        validate_environment()

    def test_validate_environment_missing_table(self):
        """Test environment validation with missing DynamoDB table name"""
        from async_external_api_handler.request_handler import validate_environment
        
        # Temporarily remove the environment variable
        original_value = os.environ.get('DYNAMODB_TABLE_NAME')
        if 'DYNAMODB_TABLE_NAME' in os.environ:
            del os.environ['DYNAMODB_TABLE_NAME']
        
        try:
            with pytest.raises(RuntimeError, match="Missing required environment variables"):
                validate_environment()
        finally:
            # Restore the environment variable
            if original_value:
                os.environ['DYNAMODB_TABLE_NAME'] = original_value


if __name__ == "__main__":
    pytest.main([__file__])