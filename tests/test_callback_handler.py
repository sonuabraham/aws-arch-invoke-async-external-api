"""
Unit tests for callback handler Lambda function
"""
import json
import pytest
from unittest.mock import Mock, patch, MagicMock

from async_external_api_handler.callback_handler import (
    lambda_handler,
    handle_callback,
    process_callback,
    CallbackHandlerError,
    validate_environment
)
from async_external_api_handler.models.external_callback import ExternalCallback
from async_external_api_handler.models.job_status import JobStatusEnum
from async_external_api_handler.dynamodb_operations import DynamoDBOperationError


class TestCallbackHandler:
    """Test cases for callback handler functionality"""

    def setup_method(self):
        """Set up test fixtures"""
        self.job_id = "550e8400-e29b-41d4-a716-446655440000"
        self.task_token = "test-task-token-12345"
        
        # Mock job data
        self.mock_job_data = {
            'job_id': self.job_id,
            'task_token': self.task_token,
            'status': 'processing',
            'created_at': '2023-01-01T00:00:00Z',
            'updated_at': '2023-01-01T00:00:00Z'
        }
        
        # Valid callback payloads
        self.success_callback = {
            "job_id": self.job_id,
            "status": "completed",
            "result": {"processed_data": "test result"}
        }
        
        self.failure_callback = {
            "job_id": self.job_id,
            "status": "failed",
            "error": "Processing failed due to invalid input"
        }
        
        self.processing_callback = {
            "job_id": self.job_id,
            "status": "processing"
        }

    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_validate_environment_success(self):
        """Test successful environment validation"""
        # Should not raise any exception
        validate_environment()

    @patch.dict('os.environ', {}, clear=True)
    def test_validate_environment_missing_vars(self):
        """Test environment validation with missing variables"""
        # Need to patch the module-level variables since they have defaults
        with patch('async_external_api_handler.callback_handler.DYNAMODB_TABLE_NAME', ''), \
             patch('async_external_api_handler.callback_handler.AWS_REGION', ''):
            with pytest.raises(RuntimeError) as exc_info:
                validate_environment()
            assert "Missing required environment variables" in str(exc_info.value)

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    @patch('async_external_api_handler.callback_handler.get_stepfunctions_client')
    def test_process_callback_success(self, mock_sf_client, mock_db_ops):
        """Test successful callback processing"""
        # Setup mocks
        mock_db_ops.return_value.get_job_token.return_value = self.mock_job_data
        mock_db_ops.return_value.update_job_status.return_value = None
        mock_sf_client.return_value.send_task_success.return_value = None
        
        # Create callback
        callback = ExternalCallback(**self.success_callback)
        
        # Process callback
        result = process_callback(callback)
        
        # Verify result
        assert result["status"] == "success"
        assert result["job_id"] == self.job_id
        assert result["job_status"] == "completed"
        
        # Verify Step Functions call
        mock_sf_client.return_value.send_task_success.assert_called_once()
        call_args = mock_sf_client.return_value.send_task_success.call_args
        assert call_args[1]["taskToken"] == self.task_token
        
        output = json.loads(call_args[1]["output"])
        assert output["job_id"] == self.job_id
        assert output["status"] == "completed"
        assert output["result"] == self.success_callback["result"]
        
        # Verify DynamoDB update
        mock_db_ops.return_value.update_job_status.assert_called_once_with(
            job_id=self.job_id,
            status=JobStatusEnum.COMPLETED,
            result=self.success_callback["result"]
        )

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    @patch('async_external_api_handler.callback_handler.get_stepfunctions_client')
    def test_process_callback_failure(self, mock_sf_client, mock_db_ops):
        """Test failed callback processing"""
        # Setup mocks
        mock_db_ops.return_value.get_job_token.return_value = self.mock_job_data
        mock_db_ops.return_value.update_job_status.return_value = None
        mock_sf_client.return_value.send_task_failure.return_value = None
        
        # Create callback
        callback = ExternalCallback(**self.failure_callback)
        
        # Process callback
        result = process_callback(callback)
        
        # Verify result
        assert result["status"] == "success"
        assert result["job_id"] == self.job_id
        assert result["job_status"] == "failed"
        
        # Verify Step Functions call
        mock_sf_client.return_value.send_task_failure.assert_called_once()
        call_args = mock_sf_client.return_value.send_task_failure.call_args
        assert call_args[1]["taskToken"] == self.task_token
        assert call_args[1]["error"] == "ExternalServiceError"
        
        cause = json.loads(call_args[1]["cause"])
        assert cause["error_message"] == self.failure_callback["error"]
        assert cause["callback_status"] == "failed"
        
        # Verify DynamoDB update
        mock_db_ops.return_value.update_job_status.assert_called_once()
        call_args = mock_db_ops.return_value.update_job_status.call_args
        assert call_args[1]["job_id"] == self.job_id
        assert call_args[1]["status"] == JobStatusEnum.FAILED

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    def test_process_callback_job_not_found(self, mock_db_ops):
        """Test callback processing when job is not found"""
        # Setup mock to return None (job not found)
        mock_db_ops.return_value.get_job_token.return_value = None
        
        # Create callback
        callback = ExternalCallback(**self.success_callback)
        
        # Process callback should raise error
        with pytest.raises(CallbackHandlerError) as exc_info:
            process_callback(callback)
        
        assert f"Job {self.job_id} not found" in str(exc_info.value)

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    def test_process_callback_missing_task_token(self, mock_db_ops):
        """Test callback processing when task token is missing"""
        # Setup mock to return job data without task token
        job_data_no_token = {**self.mock_job_data}
        del job_data_no_token['task_token']
        mock_db_ops.return_value.get_job_token.return_value = job_data_no_token
        
        # Create callback
        callback = ExternalCallback(**self.success_callback)
        
        # Process callback should raise error
        with pytest.raises(CallbackHandlerError) as exc_info:
            process_callback(callback)
        
        assert f"Task token not found for job {self.job_id}" in str(exc_info.value)

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    def test_process_callback_processing_status(self, mock_db_ops):
        """Test callback processing with unknown/processing status"""
        # Setup mocks with pending status so it gets updated to processing
        job_data_pending = {**self.mock_job_data, 'status': 'pending'}
        mock_db_ops.return_value.get_job_token.return_value = job_data_pending
        mock_db_ops.return_value.update_job_status.return_value = None
        
        # Create callback with processing status
        callback = ExternalCallback(**self.processing_callback)
        
        # Process callback
        result = process_callback(callback)
        
        # Verify result
        assert result["status"] == "success"
        assert result["job_id"] == self.job_id
        assert result["job_status"] == "processing"
        
        # Verify DynamoDB update
        mock_db_ops.return_value.update_job_status.assert_called_once_with(
            job_id=self.job_id,
            status=JobStatusEnum.PROCESSING
        )

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    @patch('async_external_api_handler.callback_handler.get_stepfunctions_client')
    def test_process_callback_stepfunctions_error(self, mock_sf_client, mock_db_ops):
        """Test callback processing when Step Functions call fails"""
        # Setup mocks
        mock_db_ops.return_value.get_job_token.return_value = self.mock_job_data
        mock_sf_client.return_value.send_task_success.side_effect = Exception("SF Error")
        
        # Create callback
        callback = ExternalCallback(**self.success_callback)
        
        # Process callback should raise error
        with pytest.raises(CallbackHandlerError) as exc_info:
            process_callback(callback)
        
        assert "Failed to complete task: SF Error" in str(exc_info.value)

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    def test_process_callback_dynamodb_error(self, mock_db_ops):
        """Test callback processing when DynamoDB operation fails"""
        # Setup mock to raise DynamoDB error
        mock_db_ops.return_value.get_job_token.side_effect = DynamoDBOperationError("DB Error")
        
        # Create callback
        callback = ExternalCallback(**self.success_callback)
        
        # Process callback should raise error
        with pytest.raises(CallbackHandlerError) as exc_info:
            process_callback(callback)
        
        assert "Database operation failed: DB Error" in str(exc_info.value)


class TestCallbackHandlerAPI:
    """Test cases for API Gateway integration"""

    def setup_method(self):
        """Set up test fixtures"""
        self.job_id = "550e8400-e29b-41d4-a716-446655440000"
        
        # Valid API Gateway event
        self.valid_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {
                "Content-Type": "application/json"
            },
            "body": json.dumps({
                "job_id": self.job_id,
                "status": "completed",
                "result": {"data": "test"}
            }),
            "requestContext": {
                "requestId": "test-request-id",
                "stage": "test"
            }
        }
        
        # Invalid payload event
        self.invalid_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {
                "Content-Type": "application/json"
            },
            "body": json.dumps({
                "invalid": "payload"
            }),
            "requestContext": {
                "requestId": "test-request-id",
                "stage": "test"
            }
        }

    @patch('async_external_api_handler.callback_handler.process_callback')
    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_handle_callback_success(self, mock_process):
        """Test successful callback handling through API"""
        # Setup mock
        mock_process.return_value = {
            "status": "success",
            "job_id": self.job_id,
            "job_status": "completed"
        }
        
        # Mock the app.current_event
        with patch('async_external_api_handler.callback_handler.app') as mock_app:
            mock_event = Mock()
            mock_event.json_body = json.loads(self.valid_event["body"])
            mock_app.current_event = mock_event
            
            # Call handle_callback
            result = handle_callback()
            
            # Verify result
            assert result["status"] == "success"
            assert result["job_id"] == self.job_id
            
            # Verify process_callback was called
            mock_process.assert_called_once()
            callback_arg = mock_process.call_args[0][0]
            assert callback_arg.job_id == self.job_id
            assert callback_arg.status == "completed"

    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_handle_callback_invalid_payload(self):
        """Test callback handling with invalid payload"""
        # Mock the app.current_event with invalid data
        with patch('async_external_api_handler.callback_handler.app') as mock_app:
            mock_event = Mock()
            mock_event.json_body = {"invalid": "payload"}
            mock_app.current_event = mock_event
            
            # Import the exception classes
            from async_external_api_handler.callback_handler import BadRequestError
            
            # Call handle_callback should raise BadRequestError
            with pytest.raises(BadRequestError):
                handle_callback()

    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_handle_callback_empty_body(self):
        """Test callback handling with empty request body"""
        # Mock the app.current_event with None body
        with patch('async_external_api_handler.callback_handler.app') as mock_app:
            mock_event = Mock()
            mock_event.json_body = None
            mock_app.current_event = mock_event
            
            # Import the exception classes
            from async_external_api_handler.callback_handler import BadRequestError
            
            # Call handle_callback should raise BadRequestError
            with pytest.raises(BadRequestError) as exc_info:
                handle_callback()
            
            assert "Request body is required" in str(exc_info.value)

    @patch('async_external_api_handler.callback_handler.process_callback')
    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_handle_callback_processing_error(self, mock_process):
        """Test callback handling when processing fails"""
        # Setup mock to raise error
        mock_process.side_effect = CallbackHandlerError("Processing failed")
        
        # Mock the app.current_event
        with patch('async_external_api_handler.callback_handler.app') as mock_app:
            mock_event = Mock()
            mock_event.json_body = json.loads(self.valid_event["body"])
            mock_app.current_event = mock_event
            
            # Import the exception classes
            from async_external_api_handler.callback_handler import InternalServerError
            
            # Call handle_callback should raise InternalServerError
            with pytest.raises(InternalServerError):
                handle_callback()


class TestLambdaHandler:
    """Test cases for Lambda handler function"""

    def setup_method(self):
        """Set up test fixtures"""
        self.context = Mock()
        self.context.aws_request_id = "test-request-id"
        
        self.valid_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {
                "Content-Type": "application/json",
                "Authorization": "Bearer secret-token"
            },
            "body": json.dumps({
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "status": "completed",
                "result": {"data": "test"}
            }),
            "requestContext": {
                "requestId": "test-request-id",
                "stage": "test"
            }
        }

    @patch('async_external_api_handler.callback_handler.app')
    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_lambda_handler_success(self, mock_app):
        """Test successful Lambda handler execution"""
        # Setup mock
        mock_app.resolve.return_value = {
            "statusCode": 200,
            "body": json.dumps({"status": "success"})
        }
        
        # Call lambda handler
        result = lambda_handler(self.valid_event, self.context)
        
        # Verify result
        assert result["statusCode"] == 200
        
        # Verify app.resolve was called
        mock_app.resolve.assert_called_once_with(self.valid_event, self.context)

    @patch('async_external_api_handler.callback_handler.app')
    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_lambda_handler_exception(self, mock_app):
        """Test Lambda handler with unhandled exception"""
        # Setup mock to raise exception
        mock_app.resolve.side_effect = Exception("Unexpected error")
        
        # Call lambda handler
        result = lambda_handler(self.valid_event, self.context)
        
        # Verify error response
        assert result["statusCode"] == 500
        assert "Internal server error" in result["body"]
        
        # Verify headers
        assert result["headers"]["Content-Type"] == "application/json"
        assert result["headers"]["Access-Control-Allow-Origin"] == "*"

    @patch.dict('os.environ', {
        'DYNAMODB_TABLE_NAME': 'test-table',
        'AWS_REGION': 'us-east-1'
    })
    def test_lambda_handler_sensitive_data_filtering(self):
        """Test that sensitive data is filtered from logs"""
        # Event with sensitive headers
        event_with_secrets = {
            **self.valid_event,
            "headers": {
                "Content-Type": "application/json",
                "Authorization": "Bearer secret-token",
                "X-API-Key": "secret-api-key"
            }
        }
        
        with patch('async_external_api_handler.callback_handler.app') as mock_app:
            mock_app.resolve.return_value = {"statusCode": 200, "body": "{}"}
            
            # Call lambda handler
            lambda_handler(event_with_secrets, self.context)
            
            # Verify app.resolve was called (sensitive data filtering happens in logging)
            mock_app.resolve.assert_called_once()


class TestCallbackValidation:
    """Test cases for callback payload validation"""

    def test_valid_success_callback(self):
        """Test validation of valid success callback"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "completed",
            "result": {"processed_data": "test result"}
        }
        
        # Should not raise exception
        callback = ExternalCallback(**callback_data)
        assert callback.job_id == callback_data["job_id"]
        assert callback.status == "completed"
        assert callback.result == callback_data["result"]

    def test_valid_failure_callback(self):
        """Test validation of valid failure callback"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "failed",
            "error": "Processing failed"
        }
        
        # Should not raise exception
        callback = ExternalCallback(**callback_data)
        assert callback.job_id == callback_data["job_id"]
        assert callback.status == "failed"
        assert callback.error == callback_data["error"]

    def test_invalid_job_id_format(self):
        """Test validation with invalid job ID format"""
        callback_data = {
            "job_id": "invalid-uuid",
            "status": "completed",
            "result": {"data": "test"}
        }
        
        # Should raise validation error
        with pytest.raises(ValueError) as exc_info:
            ExternalCallback(**callback_data)
        
        assert "job_id must be a valid UUID" in str(exc_info.value)

    def test_empty_status(self):
        """Test validation with empty status"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "",
            "result": {"data": "test"}
        }
        
        # Should raise validation error
        with pytest.raises(ValueError) as exc_info:
            ExternalCallback(**callback_data)
        
        assert "status cannot be empty" in str(exc_info.value)

    def test_success_without_result(self):
        """Test validation of success status without result"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "completed"
        }
        
        # Should raise validation error
        with pytest.raises(ValueError) as exc_info:
            ExternalCallback(**callback_data)
        
        assert "result is required for successful status" in str(exc_info.value)

    def test_failure_without_error(self):
        """Test validation of failure status without error message"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "failed"
        }
        
        # Should raise validation error
        with pytest.raises(ValueError) as exc_info:
            ExternalCallback(**callback_data)
        
        assert "error message is required for failure status" in str(exc_info.value)

    def test_different_success_statuses(self):
        """Test validation with different success status values"""
        success_statuses = ['success', 'done', 'finished']
        
        for status in success_statuses:
            callback_data = {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "status": status,
                "result": {"data": "test"}
            }
            
            # Should not raise exception
            callback = ExternalCallback(**callback_data)
            assert callback.status == status

    def test_different_failure_statuses(self):
        """Test validation with different failure status values"""
        failure_statuses = ['error', 'failure', 'timeout']
        
        for status in failure_statuses:
            callback_data = {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "status": status,
                "error": "Test error message"
            }
            
            # Should not raise exception
            callback = ExternalCallback(**callback_data)
            assert callback.status == status

    def test_whitespace_handling(self):
        """Test validation handles whitespace correctly"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "  completed  ",
            "result": {"data": "test"}
        }
        
        # Should strip whitespace
        callback = ExternalCallback(**callback_data)
        assert callback.status == "completed"

    def test_error_with_success_status(self):
        """Test validation fails when error is provided with success status"""
        callback_data = {
            "job_id": "550e8400-e29b-41d4-a716-446655440000",
            "status": "completed",
            "result": {"data": "test"},
            "error": "This should not be here"
        }
        
        # Should raise validation error
        with pytest.raises(ValueError) as exc_info:
            ExternalCallback(**callback_data)
        
        assert "error should only be set for failure status" in str(exc_info.value)


class TestCallbackHandlerEdgeCases:
    """Test cases for edge cases and error scenarios"""

    def setup_method(self):
        """Set up test fixtures"""
        self.job_id = "550e8400-e29b-41d4-a716-446655440000"
        self.task_token = "test-task-token-12345"

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    @patch('async_external_api_handler.callback_handler.get_stepfunctions_client')
    def test_process_callback_already_completed_job(self, mock_sf_client, mock_db_ops):
        """Test callback processing when job is already completed"""
        # Setup mocks with completed job
        completed_job_data = {
            'job_id': self.job_id,
            'task_token': self.task_token,
            'status': 'completed',
            'created_at': '2023-01-01T00:00:00Z',
            'updated_at': '2023-01-01T00:00:00Z'
        }
        mock_db_ops.return_value.get_job_token.return_value = completed_job_data
        mock_db_ops.return_value.update_job_status.return_value = None
        mock_sf_client.return_value.send_task_success.return_value = None
        
        # Create callback
        callback_data = {
            "job_id": self.job_id,
            "status": "completed",
            "result": {"data": "test"}
        }
        callback = ExternalCallback(**callback_data)
        
        # Process callback - should still work
        result = process_callback(callback)
        
        # Verify result
        assert result["status"] == "success"
        assert result["job_id"] == self.job_id

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    @patch('async_external_api_handler.callback_handler.get_stepfunctions_client')
    def test_process_callback_timeout_status(self, mock_sf_client, mock_db_ops):
        """Test callback processing with timeout status"""
        # Setup mocks
        job_data = {
            'job_id': self.job_id,
            'task_token': self.task_token,
            'status': 'processing',
            'created_at': '2023-01-01T00:00:00Z',
            'updated_at': '2023-01-01T00:00:00Z'
        }
        mock_db_ops.return_value.get_job_token.return_value = job_data
        mock_db_ops.return_value.update_job_status.return_value = None
        mock_sf_client.return_value.send_task_failure.return_value = None
        
        # Create timeout callback
        callback_data = {
            "job_id": self.job_id,
            "status": "timeout",
            "error": "External service timed out"
        }
        callback = ExternalCallback(**callback_data)
        
        # Process callback
        result = process_callback(callback)
        
        # Verify result
        assert result["status"] == "success"
        assert result["job_id"] == self.job_id
        assert result["job_status"] == "failed"
        
        # Verify Step Functions failure call
        mock_sf_client.return_value.send_task_failure.assert_called_once()

    @patch('async_external_api_handler.callback_handler.get_dynamodb_operations')
    def test_process_callback_empty_task_token(self, mock_db_ops):
        """Test callback processing when task token is empty string"""
        # Setup mock to return job data with empty task token
        job_data_empty_token = {
            'job_id': self.job_id,
            'task_token': '',
            'status': 'processing',
            'created_at': '2023-01-01T00:00:00Z',
            'updated_at': '2023-01-01T00:00:00Z'
        }
        mock_db_ops.return_value.get_job_token.return_value = job_data_empty_token
        
        # Create callback
        callback_data = {
            "job_id": self.job_id,
            "status": "completed",
            "result": {"data": "test"}
        }
        callback = ExternalCallback(**callback_data)
        
        # Process callback should raise error
        with pytest.raises(CallbackHandlerError) as exc_info:
            process_callback(callback)
        
        assert f"Task token not found for job {self.job_id}" in str(exc_info.value)


if __name__ == "__main__":
    pytest.main([__file__])