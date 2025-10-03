"""
Unit tests for request handler Lambda function
"""
import json
import os
import uuid
from datetime import datetime, timezone
from unittest.mock import Mock, patch, MagicMock
import pytest

from async_external_api_handler.request_handler import (
    lambda_handler, 
    create_job, 
    get_job_status,
    validate_environment,
    RequestHandlerError
)
from async_external_api_handler.models.job_request import JobRequest
from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum


class TestRequestHandler:
    """Test cases for request handler Lambda function"""

    def setup_method(self):
        """Set up test environment"""
        # Set environment variables
        os.environ['DYNAMODB_TABLE_NAME'] = 'test-async-job-tokens'
        os.environ['SQS_QUEUE_URL'] = 'https://sqs.us-east-1.amazonaws.com/123456789012/test-queue'
        os.environ['AWS_REGION'] = 'us-east-1'

    def teardown_method(self):
        """Clean up test environment"""
        # Clean up environment variables
        for var in ['DYNAMODB_TABLE_NAME', 'SQS_QUEUE_URL', 'AWS_REGION']:
            if var in os.environ:
                del os.environ[var]

    def test_validate_environment_success(self):
        """Test successful environment validation"""
        # Should not raise any exception
        validate_environment()

    def test_validate_environment_missing_dynamodb_table(self):
        """Test environment validation with missing DynamoDB table name"""
        del os.environ['DYNAMODB_TABLE_NAME']
        
        with pytest.raises(RuntimeError, match="Missing required environment variables"):
            validate_environment()

    @patch('async_external_api_handler.request_handler.get_dynamodb_ops')
    @patch('async_external_api_handler.request_handler.get_sqs_handler')
    def test_create_job_success(self, mock_get_sqs_handler, mock_get_dynamodb_ops):
        """Test successful job creation"""
        # Mock successful operations
        mock_dynamodb_ops = Mock()
        mock_sqs_handler = Mock()
        mock_get_dynamodb_ops.return_value = mock_dynamodb_ops
        mock_get_sqs_handler.return_value = mock_sqs_handler
        
        mock_dynamodb_ops.store_job_token.return_value = True
        mock_sqs_handler.send_job_request.return_value = True

        # Create test event
        event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "test"},
                "callback_url": "https://myapp.com/callback",
                "timeout_seconds": 3600
            }),
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        # Execute handler
        response = lambda_handler(event, context)
        
        # Verify response
        assert response["statusCode"] == 200
        response_body = json.loads(response["body"])
        assert "job_id" in response_body
        assert response_body["status"] == "pending"
        assert response_body["message"] == "Job created successfully"
        
        # Verify UUID format
        uuid.UUID(response_body["job_id"])  # Should not raise exception
        
        # Verify mocks were called
        mock_dynamodb_ops.store_job_token.assert_called_once()
        mock_sqs_handler.send_job_request.assert_called_once()

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    def test_create_job_invalid_request(self, mock_dynamodb_ops):
        """Test job creation with invalid request data"""
        event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "external_api_url": "invalid-url",  # Invalid URL
                "payload": {},  # Empty payload (invalid)
                "callback_url": "https://myapp.com/callback"
            }),
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 400
        response_body = json.loads(response["body"])
        assert "Invalid request" in response_body["message"]
        
        # Verify DynamoDB was not called
        mock_dynamodb_ops.store_job_token.assert_not_called()

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    def test_create_job_empty_body(self, mock_dynamodb_ops):
        """Test job creation with empty request body"""
        event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": "",
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 400
        response_body = json.loads(response["body"])
        assert "Request body is required" in response_body["message"]

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    @patch('async_external_api_handler.request_handler.sqs_handler')
    def test_create_job_dynamodb_failure(self, mock_sqs_handler, mock_dynamodb_ops):
        """Test job creation when DynamoDB operation fails"""
        from async_external_api_handler.dynamodb_operations import DynamoDBOperationError
        
        # Mock DynamoDB failure
        mock_dynamodb_ops.store_job_token.side_effect = DynamoDBOperationError("DynamoDB error")

        event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "test"},
                "callback_url": "https://myapp.com/callback"
            }),
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 500
        response_body = json.loads(response["body"])
        assert "Failed to create job" in response_body["message"]
        
        # Verify SQS was not called
        mock_sqs_handler.send_job_request.assert_not_called()

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    @patch('async_external_api_handler.request_handler.sqs_handler')
    def test_create_job_sqs_failure_with_cleanup(self, mock_sqs_handler, mock_dynamodb_ops):
        """Test job creation when SQS operation fails and DynamoDB cleanup occurs"""
        # Mock successful DynamoDB store but failed SQS send
        mock_dynamodb_ops.store_job_token.return_value = True
        mock_sqs_handler.send_job_request.return_value = False
        mock_dynamodb_ops.delete_job.return_value = True

        event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "test"},
                "callback_url": "https://myapp.com/callback"
            }),
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 500
        response_body = json.loads(response["body"])
        assert "Failed to queue job for processing" in response_body["message"]
        
        # Verify cleanup was called
        mock_dynamodb_ops.delete_job.assert_called_once()

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    def test_get_job_status_success(self, mock_dynamodb_ops):
        """Test successful job status retrieval"""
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

        event = {
            "httpMethod": "GET",
            "path": f"/jobs/{job_id}",
            "pathParameters": {"job_id": job_id},
            "headers": {},
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 200
        response_body = json.loads(response["body"])
        assert response_body["job_id"] == job_id
        assert response_body["status"] == "completed"
        assert response_body["result"] == {"output": "success"}
        assert "created_at" in response_body
        assert "updated_at" in response_body

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    def test_get_job_status_not_found(self, mock_dynamodb_ops):
        """Test job status retrieval for non-existent job"""
        job_id = str(uuid.uuid4())
        
        # Mock job not found
        mock_dynamodb_ops.get_job_status.return_value = None

        event = {
            "httpMethod": "GET",
            "path": f"/jobs/{job_id}",
            "pathParameters": {"job_id": job_id},
            "headers": {},
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 404
        response_body = json.loads(response["body"])
        assert response_body["error"] == "Job not found"

    def test_get_job_status_invalid_job_id(self):
        """Test job status retrieval with invalid job ID format"""
        invalid_job_id = "invalid-uuid"

        event = {
            "httpMethod": "GET",
            "path": f"/jobs/{invalid_job_id}",
            "pathParameters": {"job_id": invalid_job_id},
            "headers": {},
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 400
        response_body = json.loads(response["body"])
        assert "Invalid job ID format" in response_body["message"]

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    def test_get_job_status_dynamodb_error(self, mock_dynamodb_ops):
        """Test job status retrieval when DynamoDB operation fails"""
        from async_external_api_handler.dynamodb_operations import DynamoDBOperationError
        
        job_id = str(uuid.uuid4())
        
        # Mock DynamoDB error
        mock_dynamodb_ops.get_job_status.side_effect = DynamoDBOperationError("DynamoDB error")

        event = {
            "httpMethod": "GET",
            "path": f"/jobs/{job_id}",
            "pathParameters": {"job_id": job_id},
            "headers": {},
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 500
        response_body = json.loads(response["body"])
        assert "Failed to retrieve job status" in response_body["message"]

    def test_lambda_handler_unhandled_exception(self):
        """Test lambda handler with unhandled exception"""
        # Create malformed event that will cause an exception
        event = {"invalid": "event"}
        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 500
        response_body = json.loads(response["body"])
        assert response_body["error"] == "Internal server error"

    @patch('async_external_api_handler.request_handler.dynamodb_ops')
    def test_get_job_status_with_error_details(self, mock_dynamodb_ops):
        """Test job status retrieval for failed job with error details"""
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

        event = {
            "httpMethod": "GET",
            "path": f"/jobs/{job_id}",
            "pathParameters": {"job_id": job_id},
            "headers": {},
            "requestContext": {"requestId": "test-request-id"}
        }

        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response["statusCode"] == 200
        response_body = json.loads(response["body"])
        assert response_body["job_id"] == job_id
        assert response_body["status"] == "failed"
        assert response_body["error_details"] == {"error": "External API timeout", "code": "TIMEOUT"}
        assert "result" not in response_body  # Should not have result for failed job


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


if __name__ == "__main__":
    pytest.main([__file__])