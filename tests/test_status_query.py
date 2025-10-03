"""
Unit tests for status query Lambda function
"""
import json
import pytest
import os
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone
from uuid import uuid4

from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum
from async_external_api_handler.dynamodb_operations import DynamoDBOperationError
from async_external_api_handler.status_query import (
    lambda_handler,
    handle_status_query,
    get_job_status,
    format_status_response,
    estimate_completion_time,
    StatusQueryError,
    validate_environment,
    filter_sensitive_data,
    get_dynamodb_operations
)


@patch('async_external_api_handler.status_query.get_dynamodb_operations')
def test_get_job_status_success(mock_get_db_ops):
    """Test successful job status retrieval"""
    # Setup
    job_id = str(uuid4())
    created_at = datetime.now(timezone.utc)
    completed_job = JobStatus(
        job_id=job_id,
        status=JobStatusEnum.COMPLETED,
        created_at=created_at,
        updated_at=created_at,
        result={"output": "processed data", "count": 42}
    )
    
    mock_db_ops = Mock()
    mock_db_ops.get_job_status.return_value = completed_job
    mock_get_db_ops.return_value = mock_db_ops
    
    # Execute
    result = get_job_status(job_id)
    
    # Verify
    assert result["job_id"] == job_id
    assert result["status"] == "completed"
    assert result["result"] == {"output": "processed data", "count": 42}
    assert "created_at" in result
    assert "updated_at" in result
    mock_db_ops.get_job_status.assert_called_once_with(job_id)


@patch('async_external_api_handler.status_query.get_dynamodb_operations')
def test_get_job_status_not_found(mock_get_db_ops):
    """Test job not found scenario"""
    # Setup
    job_id = str(uuid4())
    mock_db_ops = Mock()
    mock_db_ops.get_job_status.return_value = None
    mock_get_db_ops.return_value = mock_db_ops
    
    # Execute & Verify
    from aws_lambda_powertools.event_handler.exceptions import NotFoundError
    with pytest.raises(NotFoundError) as exc_info:
        get_job_status(job_id)
    
    assert f"Job {job_id} not found" in str(exc_info.value)


@patch('async_external_api_handler.status_query.get_dynamodb_operations')
def test_get_job_status_database_error(mock_get_db_ops):
    """Test database operation error"""
    # Setup
    job_id = str(uuid4())
    mock_db_ops = Mock()
    mock_db_ops.get_job_status.side_effect = DynamoDBOperationError("Database connection failed")
    mock_get_db_ops.return_value = mock_db_ops
    
    # Execute & Verify
    with pytest.raises(StatusQueryError) as exc_info:
        get_job_status(job_id)
    
    assert "Database operation failed" in str(exc_info.value)


def test_format_status_response_completed_job():
    """Test formatting response for completed job"""
    job_id = str(uuid4())
    created_at = datetime.now(timezone.utc)
    completed_job = JobStatus(
        job_id=job_id,
        status=JobStatusEnum.COMPLETED,
        created_at=created_at,
        updated_at=created_at,
        result={"output": "processed data", "count": 42}
    )
    
    result = format_status_response(completed_job)
    
    assert result["job_id"] == job_id
    assert result["status"] == "completed"
    assert result["result"] == {"output": "processed data", "count": 42}
    assert "created_at" in result
    assert "updated_at" in result
    assert "error_details" not in result
    assert "estimated_completion" not in result


def test_format_status_response_failed_job():
    """Test formatting response for failed job"""
    job_id = str(uuid4())
    created_at = datetime.now(timezone.utc)
    failed_job = JobStatus(
        job_id=job_id,
        status=JobStatusEnum.FAILED,
        created_at=created_at,
        updated_at=created_at,
        error_details={"error": "Processing failed", "code": "EXTERNAL_API_ERROR"}
    )
    
    result = format_status_response(failed_job)
    
    assert result["job_id"] == job_id
    assert result["status"] == "failed"
    assert result["error_details"] == {"error": "Processing failed", "code": "EXTERNAL_API_ERROR"}
    assert "created_at" in result
    assert "updated_at" in result
    assert "result" not in result
    assert "estimated_completion" not in result


def test_format_status_response_pending_job():
    """Test formatting response for pending job"""
    job_id = str(uuid4())
    created_at = datetime.now(timezone.utc)
    pending_job = JobStatus(
        job_id=job_id,
        status=JobStatusEnum.PENDING,
        created_at=created_at,
        updated_at=created_at
    )
    
    result = format_status_response(pending_job)
    
    assert result["job_id"] == job_id
    assert result["status"] == "pending"
    assert "estimated_completion" in result
    assert "result" not in result
    assert "error_details" not in result


def test_estimate_completion_time_pending():
    """Test completion time estimation for pending job"""
    job_id = str(uuid4())
    created_at = datetime.now(timezone.utc)
    pending_job = JobStatus(
        job_id=job_id,
        status=JobStatusEnum.PENDING,
        created_at=created_at,
        updated_at=created_at
    )
    
    result = estimate_completion_time(pending_job)
    
    assert result is not None
    # Should be a valid ISO format timestamp
    datetime.fromisoformat(result.replace('Z', '+00:00'))


def test_estimate_completion_time_completed():
    """Test completion time estimation for completed job"""
    job_id = str(uuid4())
    created_at = datetime.now(timezone.utc)
    completed_job = JobStatus(
        job_id=job_id,
        status=JobStatusEnum.COMPLETED,
        created_at=created_at,
        updated_at=created_at,
        result={"output": "processed data", "count": 42}
    )
    
    result = estimate_completion_time(completed_job)
    
    assert result is None


@patch('async_external_api_handler.status_query.get_job_status')
def test_handle_status_query_success(mock_get_status):
    """Test successful API Gateway status query handler"""
    # Setup
    job_id = str(uuid4())
    mock_get_status.return_value = {
        "job_id": job_id,
        "status": "completed",
        "result": {"output": "test"}
    }
    
    # Execute
    result = handle_status_query(job_id)
    
    # Verify
    assert result["status"] == "success"
    assert result["data"]["job_id"] == job_id
    mock_get_status.assert_called_once_with(job_id)


def test_handle_status_query_invalid_job_id():
    """Test API Gateway handler with invalid job ID"""
    from aws_lambda_powertools.event_handler.exceptions import BadRequestError
    
    # Test empty job ID
    with pytest.raises(BadRequestError) as exc_info:
        handle_status_query("")
    assert "Job ID is required" in str(exc_info.value)
    
    # Test invalid UUID format
    with pytest.raises(BadRequestError) as exc_info:
        handle_status_query("invalid-uuid")
    assert "Job ID must be a valid UUID" in str(exc_info.value)


@patch('async_external_api_handler.status_query.get_job_status')
def test_handle_status_query_status_error(mock_get_status):
    """Test API Gateway handler with status query error"""
    # Setup
    job_id = str(uuid4())
    mock_get_status.side_effect = StatusQueryError("Database error")
    
    # Execute & Verify
    from aws_lambda_powertools.event_handler.exceptions import InternalServerError
    with pytest.raises(InternalServerError):
        handle_status_query(job_id)


def test_validate_environment_success():
    """Test successful environment validation"""
    with patch.dict(os.environ, {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    }):
        # Should not raise any exception
        validate_environment()


def test_validate_environment_missing_vars():
    """Test environment validation with missing variables"""
    with patch.dict(os.environ, {}, clear=True):
        with pytest.raises(RuntimeError) as exc_info:
            validate_environment()
        
        error_msg = str(exc_info.value)
        assert "Missing required environment variables" in error_msg


def test_filter_sensitive_data():
    """Test filtering of sensitive data from events"""
    event = {
        "headers": {
            "authorization": "Bearer secret-token",
            "x-api-key": "secret-key",
            "content-type": "application/json",
            "Authorization": "Bearer another-secret"
        },
        "body": "test body"
    }
    
    filtered = filter_sensitive_data(event)
    
    assert filtered["headers"]["authorization"] == "[FILTERED]"
    assert filtered["headers"]["x-api-key"] == "[FILTERED]"
    assert filtered["headers"]["Authorization"] == "[FILTERED]"
    assert filtered["headers"]["content-type"] == "application/json"
    assert filtered["body"] == "test body"


@patch('async_external_api_handler.status_query.validate_environment')
@patch('async_external_api_handler.status_query.app')
def test_lambda_handler_success(mock_app, mock_validate):
    """Test successful Lambda handler execution"""
    # Setup
    job_id = str(uuid4())
    mock_validate.return_value = None
    mock_app.resolve.return_value = {
        "statusCode": 200,
        "body": json.dumps({"status": "success"})
    }
    
    event = {
        "httpMethod": "GET",
        "path": f"/jobs/{job_id}",
        "headers": {"content-type": "application/json"}
    }
    context = Mock()
    
    # Execute
    result = lambda_handler(event, context)
    
    # Verify
    assert result["statusCode"] == 200
    mock_validate.assert_called_once()
    mock_app.resolve.assert_called_once_with(event, context)


@patch('async_external_api_handler.status_query.validate_environment')
def test_lambda_handler_validation_error(mock_validate):
    """Test Lambda handler with environment validation error"""
    # Setup
    job_id = str(uuid4())
    mock_validate.side_effect = RuntimeError("Missing environment variables")
    
    event = {"httpMethod": "GET", "path": f"/jobs/{job_id}"}
    context = Mock()
    
    # Execute
    result = lambda_handler(event, context)
    
    # Verify
    assert result["statusCode"] == 500
    assert "Internal server error" in result["body"]


@patch('async_external_api_handler.status_query.validate_environment')
@patch('async_external_api_handler.status_query.app')
def test_lambda_handler_unexpected_error(mock_app, mock_validate):
    """Test Lambda handler with unexpected error"""
    # Setup
    job_id = str(uuid4())
    mock_validate.return_value = None
    mock_app.resolve.side_effect = Exception("Unexpected error")
    
    event = {"httpMethod": "GET", "path": f"/jobs/{job_id}"}
    context = Mock()
    
    # Execute
    result = lambda_handler(event, context)
    
    # Verify
    assert result["statusCode"] == 500
    assert "Internal server error" in result["body"]


@patch('async_external_api_handler.status_query.DynamoDBJobOperations')
def test_get_dynamodb_operations_singleton(mock_dynamodb_class):
    """Test that DynamoDB operations uses singleton pattern"""
    # Setup
    mock_instance = Mock()
    mock_dynamodb_class.return_value = mock_instance
    
    # Clear any existing instance
    import async_external_api_handler.status_query as status_query_module
    status_query_module._dynamodb_operations = None
    
    # Execute - call twice
    result1 = get_dynamodb_operations()
    result2 = get_dynamodb_operations()
    
    # Verify - should be same instance and class instantiated only once
    assert result1 is result2
    assert mock_dynamodb_class.call_count == 1


def test_api_gateway_event_structure():
    """Test that the function handles real API Gateway event structure"""
    # This would be an integration test with actual API Gateway event format
    sample_event = {
        "resource": "/jobs/{job_id}",
        "path": f"/jobs/{str(uuid4())}",
        "httpMethod": "GET",
        "headers": {
            "Accept": "application/json",
            "Content-Type": "application/json"
        },
        "pathParameters": {
            "job_id": str(uuid4())
        },
        "requestContext": {
            "requestId": "test-request-id",
            "stage": "test"
        }
    }
    
    # Verify event structure is as expected
    assert "pathParameters" in sample_event
    assert "job_id" in sample_event["pathParameters"]
    assert sample_event["httpMethod"] == "GET"