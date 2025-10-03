"""
Unit tests for request handler core logic
"""
import uuid
from datetime import datetime, timezone
from unittest.mock import Mock, patch
import pytest

from async_external_api_handler.request_handler_core import RequestHandlerCore
from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum
from async_external_api_handler.dynamodb_operations import DynamoDBOperationError


class TestRequestHandlerCore:
    """Test cases for request handler core logic"""

    def setup_method(self):
        """Set up test environment"""
        self.handler = RequestHandlerCore(
            dynamodb_table_name="test-table",
            sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/test-queue",
            aws_region="us-east-1"
        )

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    @patch('async_external_api_handler.request_handler_core.SQSMessageHandler')
    def test_create_job_success(self, mock_sqs_class, mock_dynamodb_class):
        """Test successful job creation"""
        # Mock the operations
        mock_dynamodb_ops = Mock()
        mock_sqs_handler = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        mock_sqs_class.return_value = mock_sqs_handler
        
        mock_dynamodb_ops.store_job_token.return_value = True
        mock_sqs_handler.send_job_request.return_value = True
        
        # Create new handler instance to use mocked classes
        handler = RequestHandlerCore("test-table", "test-queue")
        
        # Test data
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback",
            "timeout_seconds": 3600
        }
        
        # Execute
        result = handler.create_job(request_data)
        
        # Verify
        assert "job_id" in result
        assert result["status"] == "pending"
        assert result["message"] == "Job created successfully"
        
        # Verify UUID format
        uuid.UUID(result["job_id"])  # Should not raise exception
        
        # Verify mocks were called
        mock_dynamodb_ops.store_job_token.assert_called_once()
        mock_sqs_handler.send_job_request.assert_called_once()

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    def test_create_job_invalid_request(self, mock_dynamodb_class):
        """Test job creation with invalid request data"""
        mock_dynamodb_ops = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        
        handler = RequestHandlerCore("test-table")
        
        # Invalid request data
        request_data = {
            "external_api_url": "invalid-url",  # Invalid URL
            "payload": {},  # Empty payload (invalid)
            "callback_url": "https://myapp.com/callback"
        }
        
        # Execute and verify exception
        with pytest.raises(ValueError, match="Invalid request"):
            handler.create_job(request_data)
        
        # Verify DynamoDB was not called
        mock_dynamodb_ops.store_job_token.assert_not_called()

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    @patch('async_external_api_handler.request_handler_core.SQSMessageHandler')
    def test_create_job_dynamodb_failure(self, mock_sqs_class, mock_dynamodb_class):
        """Test job creation when DynamoDB operation fails"""
        mock_dynamodb_ops = Mock()
        mock_sqs_handler = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        mock_sqs_class.return_value = mock_sqs_handler
        
        # Mock DynamoDB failure
        mock_dynamodb_ops.store_job_token.side_effect = DynamoDBOperationError("DynamoDB error")
        
        handler = RequestHandlerCore("test-table", "test-queue")
        
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback"
        }
        
        # Execute and verify exception
        with pytest.raises(RuntimeError, match="Failed to create job"):
            handler.create_job(request_data)
        
        # Verify SQS was not called
        mock_sqs_handler.send_job_request.assert_not_called()

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    @patch('async_external_api_handler.request_handler_core.SQSMessageHandler')
    def test_create_job_sqs_failure_with_cleanup(self, mock_sqs_class, mock_dynamodb_class):
        """Test job creation when SQS operation fails and DynamoDB cleanup occurs"""
        mock_dynamodb_ops = Mock()
        mock_sqs_handler = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        mock_sqs_class.return_value = mock_sqs_handler
        
        # Mock successful DynamoDB store but failed SQS send
        mock_dynamodb_ops.store_job_token.return_value = True
        mock_sqs_handler.send_job_request.return_value = False
        mock_dynamodb_ops.delete_job.return_value = True
        
        handler = RequestHandlerCore("test-table", "test-queue")
        
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback"
        }
        
        # Execute and verify exception
        with pytest.raises(RuntimeError, match="Failed to queue job for processing"):
            handler.create_job(request_data)
        
        # Verify cleanup was called
        mock_dynamodb_ops.delete_job.assert_called_once()

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    def test_get_job_status_success(self, mock_dynamodb_class):
        """Test successful job status retrieval"""
        mock_dynamodb_ops = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        
        job_id = str(uuid.uuid4())
        
        # Mock job status
        mock_job_status = JobStatus(
            job_id=job_id,
            status=JobStatusEnum.COMPLETED,
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
            result={"output": "success"}
        )
        mock_dynamodb_ops.get_job_status.return_value = mock_job_status
        
        handler = RequestHandlerCore("test-table")
        
        # Execute
        result = handler.get_job_status(job_id)
        
        # Verify
        assert result["job_id"] == job_id
        assert result["status"] == "completed"
        assert result["result"] == {"output": "success"}
        assert "created_at" in result
        assert "updated_at" in result
        
        # Verify mock was called
        mock_dynamodb_ops.get_job_status.assert_called_once_with(job_id)

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    def test_get_job_status_not_found(self, mock_dynamodb_class):
        """Test job status retrieval for non-existent job"""
        mock_dynamodb_ops = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        
        job_id = str(uuid.uuid4())
        
        # Mock job not found
        mock_dynamodb_ops.get_job_status.return_value = None
        
        handler = RequestHandlerCore("test-table")
        
        # Execute
        result = handler.get_job_status(job_id)
        
        # Verify
        assert result["error"] == "Job not found"
        assert result["status_code"] == 404

    def test_get_job_status_invalid_job_id(self):
        """Test job status retrieval with invalid job ID format"""
        handler = RequestHandlerCore("test-table")
        invalid_job_id = "invalid-uuid"
        
        # Execute and verify exception
        with pytest.raises(ValueError, match="Invalid job ID format"):
            handler.get_job_status(invalid_job_id)

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    def test_get_job_status_dynamodb_error(self, mock_dynamodb_class):
        """Test job status retrieval when DynamoDB operation fails"""
        mock_dynamodb_ops = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        
        job_id = str(uuid.uuid4())
        
        # Mock DynamoDB error
        mock_dynamodb_ops.get_job_status.side_effect = DynamoDBOperationError("DynamoDB error")
        
        handler = RequestHandlerCore("test-table")
        
        # Execute and verify exception
        with pytest.raises(RuntimeError, match="Failed to retrieve job status"):
            handler.get_job_status(job_id)

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    def test_get_job_status_with_error_details(self, mock_dynamodb_class):
        """Test job status retrieval for failed job with error details"""
        mock_dynamodb_ops = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        
        job_id = str(uuid.uuid4())
        
        # Mock failed job status
        mock_job_status = JobStatus(
            job_id=job_id,
            status=JobStatusEnum.FAILED,
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
            error_details={"error": "External API timeout", "code": "TIMEOUT"}
        )
        mock_dynamodb_ops.get_job_status.return_value = mock_job_status
        
        handler = RequestHandlerCore("test-table")
        
        # Execute
        result = handler.get_job_status(job_id)
        
        # Verify
        assert result["job_id"] == job_id
        assert result["status"] == "failed"
        assert result["error_details"] == {"error": "External API timeout", "code": "TIMEOUT"}
        assert "result" not in result  # Should not have result for failed job

    def test_validate_environment_success(self):
        """Test successful environment validation"""
        handler = RequestHandlerCore("test-table")
        
        required_vars = {
            "DYNAMODB_TABLE_NAME": "test-table",
            "AWS_REGION": "us-east-1"
        }
        
        # Should not raise any exception
        handler.validate_environment(required_vars)

    def test_validate_environment_missing_vars(self):
        """Test environment validation with missing variables"""
        handler = RequestHandlerCore("test-table")
        
        required_vars = {
            "DYNAMODB_TABLE_NAME": "test-table",
            "MISSING_VAR": None,
            "ANOTHER_MISSING": ""
        }
        
        # Should raise exception
        with pytest.raises(RuntimeError, match="Missing required environment variables"):
            handler.validate_environment(required_vars)

    @patch('async_external_api_handler.request_handler_core.DynamoDBJobOperations')
    def test_create_job_without_sqs(self, mock_dynamodb_class):
        """Test job creation without SQS handler"""
        mock_dynamodb_ops = Mock()
        mock_dynamodb_class.return_value = mock_dynamodb_ops
        mock_dynamodb_ops.store_job_token.return_value = True
        
        # Create handler without SQS
        handler = RequestHandlerCore("test-table", sqs_queue_url=None)
        
        request_data = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test"},
            "callback_url": "https://myapp.com/callback"
        }
        
        # Execute
        result = handler.create_job(request_data)
        
        # Verify
        assert "job_id" in result
        assert result["status"] == "pending"
        
        # Verify only DynamoDB was called
        mock_dynamodb_ops.store_job_token.assert_called_once()


if __name__ == "__main__":
    pytest.main([__file__])