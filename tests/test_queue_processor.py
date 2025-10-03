"""
Unit tests for Queue Processor Lambda Function
"""
import json
import time
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone
from requests.exceptions import HTTPError, Timeout, RequestException
import requests

from async_external_api_handler.queue_processor import (
    RateLimiter,
    ExternalApiClient,
    QueueProcessor,
    ExternalApiError,
    lambda_handler
)
from async_external_api_handler.models.job_status import JobStatusEnum
from async_external_api_handler.models.job_request import JobRequest


class TestRateLimiter:
    """Test cases for RateLimiter class"""
    
    def test_rate_limiter_initialization(self):
        """Test rate limiter initialization"""
        limiter = RateLimiter(10)
        assert limiter.rate_per_second == 10
        assert limiter.tokens == 10
        assert limiter.max_tokens == 10
    
    def test_acquire_token_success(self):
        """Test successful token acquisition"""
        limiter = RateLimiter(10)
        assert limiter.acquire() is True
        assert limiter.tokens == 9
    
    def test_acquire_token_rate_limited(self):
        """Test rate limiting when no tokens available"""
        limiter = RateLimiter(1)
        # Consume all tokens
        assert limiter.acquire() is True
        # Should be rate limited now
        assert limiter.acquire() is False
    
    def test_token_replenishment(self):
        """Test token replenishment over time"""
        limiter = RateLimiter(2)  # 2 tokens per second
        
        # Consume all tokens
        limiter.acquire()
        limiter.acquire()
        assert limiter.acquire() is False
        
        # Wait for token replenishment
        time.sleep(0.6)  # Should add ~1.2 tokens
        assert limiter.acquire() is True
    
    def test_wait_time_calculation(self):
        """Test wait time calculation"""
        limiter = RateLimiter(2)
        
        # Consume all tokens
        limiter.acquire()
        limiter.acquire()
        
        wait_time = limiter.wait_time()
        assert wait_time > 0
        assert wait_time <= 0.5  # Should be less than 0.5 seconds for 2 tokens/sec


class TestExternalApiClient:
    """Test cases for ExternalApiClient class"""
    
    def setup_method(self):
        """Set up test fixtures"""
        self.client = ExternalApiClient(timeout=30)
    
    @patch('requests.Session.post')
    def test_successful_api_call(self, mock_post):
        """Test successful external API call"""
        # Mock successful response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"result": "success"}
        mock_response.raise_for_status.return_value = None
        mock_response.content = b'{"result": "success"}'
        mock_post.return_value = mock_response
        
        result = self.client.call_external_api(
            "https://api.example.com/test",
            {"data": "test"}
        )
        
        assert result["success"] is True
        assert result["status_code"] == 200
        assert result["data"] == {"result": "success"}
        assert "duration_ms" in result
    
    @patch('requests.Session.post')
    def test_api_call_timeout(self, mock_post):
        """Test API call timeout handling"""
        mock_post.side_effect = Timeout("Request timed out")
        
        with pytest.raises(ExternalApiError) as exc_info:
            self.client.call_external_api(
                "https://api.example.com/test",
                {"data": "test"}
            )
        
        assert "timed out" in str(exc_info.value)
    
    @patch('requests.Session.post')
    def test_api_call_http_error(self, mock_post):
        """Test HTTP error handling"""
        mock_response = Mock()
        mock_response.status_code = 500
        mock_response.json.return_value = {"error": "Internal server error"}
        mock_response.content = b'{"error": "Internal server error"}'
        
        http_error = HTTPError("500 Server Error")
        http_error.response = mock_response
        mock_post.return_value = mock_response
        mock_response.raise_for_status.side_effect = http_error
        
        with pytest.raises(ExternalApiError) as exc_info:
            self.client.call_external_api(
                "https://api.example.com/test",
                {"data": "test"}
            )
        
        assert "HTTP error 500" in str(exc_info.value)
        assert exc_info.value.details["status_code"] == 500
    
    @patch('requests.Session.post')
    def test_api_call_request_exception(self, mock_post):
        """Test general request exception handling"""
        mock_post.side_effect = RequestException("Connection error")
        
        with pytest.raises(ExternalApiError) as exc_info:
            self.client.call_external_api(
                "https://api.example.com/test",
                {"data": "test"}
            )
        
        assert "Request error" in str(exc_info.value)
    
    @patch('requests.Session.post')
    def test_api_call_json_decode_error(self, mock_post):
        """Test handling of non-JSON responses"""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.side_effect = json.JSONDecodeError("Invalid JSON", "", 0)
        mock_response.text = "Plain text response"
        mock_response.raise_for_status.return_value = None
        mock_response.content = b'Plain text response'
        mock_post.return_value = mock_response
        
        result = self.client.call_external_api(
            "https://api.example.com/test",
            {"data": "test"}
        )
        
        assert result["success"] is True
        assert result["data"] == {"raw_response": "Plain text response"}


class TestQueueProcessor:
    """Test cases for QueueProcessor class"""
    
    def setup_method(self):
        """Set up test fixtures"""
        with patch.multiple(
            'async_external_api_handler.queue_processor',
            SQS_QUEUE_URL='https://sqs.us-east-1.amazonaws.com/123456789012/test-queue',
            DYNAMODB_TABLE_NAME='test-table',
            RATE_LIMIT_PER_SECOND=10,
            MAX_QUEUE_SIZE=1000,
            EXTERNAL_API_TIMEOUT=30,
            AWS_REGION='us-east-1'
        ):
            with patch('async_external_api_handler.queue_processor.SQSMessageHandler'), \
                 patch('async_external_api_handler.queue_processor.QueueMonitor'), \
                 patch('async_external_api_handler.queue_processor.DynamoDBJobOperations'), \
                 patch('async_external_api_handler.queue_processor.ExternalApiClient'), \
                 patch('async_external_api_handler.queue_processor.RateLimiter'):
                
                self.processor = QueueProcessor()
                
                # Mock the dependencies
                self.processor.sqs_handler = Mock()
                self.processor.queue_monitor = Mock()
                self.processor.dynamodb_ops = Mock()
                self.processor.api_client = Mock()
                self.processor.rate_limiter = Mock()
    
    def test_process_message_success(self):
        """Test successful message processing"""
        # Setup mocks
        self.processor.rate_limiter.acquire.return_value = True
        self.processor.api_client.call_external_api.return_value = {
            "success": True,
            "status_code": 200,
            "data": {"result": "success"},
            "duration_ms": 150
        }
        
        message = {
            'Body': json.dumps({
                'job_id': 'test-job-123',
                'request_data': {
                    'external_api_url': 'https://api.example.com/test',
                    'payload': {'data': 'test'},
                    'callback_url': 'https://callback.example.com'
                }
            }),
            'MessageId': 'msg-123'
        }
        
        result = self.processor.process_message(message)
        
        assert result is True
        self.processor.dynamodb_ops.update_job_status.assert_any_call(
            'test-job-123', JobStatusEnum.PROCESSING
        )
        self.processor.dynamodb_ops.update_job_status.assert_any_call(
            'test-job-123', JobStatusEnum.COMPLETED, result=self.processor.api_client.call_external_api.return_value
        )
    
    def test_process_message_rate_limited(self):
        """Test message processing with rate limiting"""
        # Setup rate limiting
        self.processor.rate_limiter.acquire.side_effect = [False, True]
        self.processor.rate_limiter.wait_time.return_value = 0.1
        
        self.processor.api_client.call_external_api.return_value = {
            "success": True,
            "status_code": 200,
            "data": {"result": "success"},
            "duration_ms": 150
        }
        
        message = {
            'Body': json.dumps({
                'job_id': 'test-job-123',
                'request_data': {
                    'external_api_url': 'https://api.example.com/test',
                    'payload': {'data': 'test'},
                    'callback_url': 'https://callback.example.com'
                }
            }),
            'MessageId': 'msg-123'
        }
        
        with patch('time.sleep') as mock_sleep:
            result = self.processor.process_message(message)
        
        assert result is True
        mock_sleep.assert_called_once_with(0.1)
        assert self.processor.rate_limiter.acquire.call_count == 2
    
    def test_process_message_api_error(self):
        """Test message processing with API error"""
        self.processor.rate_limiter.acquire.return_value = True
        self.processor.api_client.call_external_api.side_effect = ExternalApiError(
            "API call failed", {"status_code": 500}
        )
        
        message = {
            'Body': json.dumps({
                'job_id': 'test-job-123',
                'request_data': {
                    'external_api_url': 'https://api.example.com/test',
                    'payload': {'data': 'test'},
                    'callback_url': 'https://callback.example.com'
                }
            }),
            'MessageId': 'msg-123'
        }
        
        result = self.processor.process_message(message)
        
        assert result is False
        self.processor.dynamodb_ops.update_job_status.assert_any_call(
            'test-job-123', JobStatusEnum.PROCESSING
        )
        # Check that failed status was set with error details
        call_args = self.processor.dynamodb_ops.update_job_status.call_args_list[-1]
        assert call_args[0][1] == JobStatusEnum.FAILED
        assert 'error_details' in call_args[1]
    
    def test_process_message_invalid_format(self):
        """Test processing message with invalid format"""
        message = {
            'Body': json.dumps({
                'invalid': 'format'
            }),
            'MessageId': 'msg-123'
        }
        
        result = self.processor.process_message(message)
        
        assert result is False
    
    def test_process_batch(self):
        """Test batch processing of messages"""
        messages = [
            {
                'Body': json.dumps({
                    'job_id': 'job-1',
                    'request_data': {
                        'external_api_url': 'https://api.example.com/test',
                        'payload': {'data': 'test1'},
                        'callback_url': 'https://callback.example.com'
                    }
                }),
                'MessageId': 'msg-1',
                'ReceiptHandle': 'handle-1'
            },
            {
                'Body': json.dumps({
                    'job_id': 'job-2',
                    'request_data': {
                        'external_api_url': 'https://api.example.com/test',
                        'payload': {'data': 'test2'},
                        'callback_url': 'https://callback.example.com'
                    }
                }),
                'MessageId': 'msg-2',
                'ReceiptHandle': 'handle-2'
            }
        ]
        
        # Mock successful processing
        with patch.object(self.processor, 'process_message', return_value=True):
            self.processor.sqs_handler.delete_message.return_value = True
            
            stats = self.processor.process_batch(messages)
        
        assert stats['total'] == 2
        assert stats['successful'] == 2
        assert stats['failed'] == 0
        assert stats['deleted'] == 2
    
    def test_monitor_and_adjust(self):
        """Test queue monitoring and adjustment"""
        mock_recommendation = {
            'current_queue_size': 500,
            'max_queue_size': 1000,
            'scale_up': False,
            'scale_down': False,
            'recommended_batch_size': 3,
            'recommended_concurrency': 2
        }
        
        self.processor.queue_monitor.get_scaling_recommendation.return_value = mock_recommendation
        
        result = self.processor.monitor_and_adjust()
        
        assert result == mock_recommendation
        self.processor.sqs_handler.publish_queue_metrics.assert_called_once()


class TestLambdaHandler:
    """Test cases for Lambda handler function"""
    
    @patch('async_external_api_handler.queue_processor.QueueProcessor')
    def test_lambda_handler_success(self, mock_processor_class):
        """Test successful lambda handler execution"""
        mock_processor = Mock()
        mock_processor_class.return_value = mock_processor
        
        mock_processor.monitor_and_adjust.return_value = {'current_queue_size': 10}
        mock_processor.process_batch.return_value = {
            'total': 2,
            'successful': 2,
            'failed': 0,
            'deleted': 2
        }
        
        event = {
            'Records': [
                {'Body': '{"job_id": "job-1", "request_data": {}}'},
                {'Body': '{"job_id": "job-2", "request_data": {}}'}
            ]
        }
        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response['statusCode'] == 200
        body = json.loads(response['body'])
        assert body['message'] == 'All messages processed successfully'
        assert body['stats']['total'] == 2
    
    @patch('async_external_api_handler.queue_processor.QueueProcessor')
    def test_lambda_handler_no_records(self, mock_processor_class):
        """Test lambda handler with no SQS records"""
        mock_processor = Mock()
        mock_processor_class.return_value = mock_processor
        
        mock_processor.monitor_and_adjust.return_value = {'current_queue_size': 0}
        
        event = {'Records': []}
        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response['statusCode'] == 200
        body = json.loads(response['body'])
        assert body['message'] == 'No records to process'
    
    @patch('async_external_api_handler.queue_processor.QueueProcessor')
    def test_lambda_handler_partial_success(self, mock_processor_class):
        """Test lambda handler with partial success"""
        mock_processor = Mock()
        mock_processor_class.return_value = mock_processor
        
        mock_processor.monitor_and_adjust.return_value = {'current_queue_size': 10}
        mock_processor.process_batch.return_value = {
            'total': 3,
            'successful': 2,
            'failed': 1,
            'deleted': 2
        }
        
        event = {
            'Records': [
                {'Body': '{"job_id": "job-1", "request_data": {}}'},
                {'Body': '{"job_id": "job-2", "request_data": {}}'},
                {'Body': '{"job_id": "job-3", "request_data": {}}'}
            ]
        }
        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response['statusCode'] == 207  # Multi-status
        body = json.loads(response['body'])
        assert body['message'] == 'Partial success'
    
    @patch('async_external_api_handler.queue_processor.QueueProcessor')
    def test_lambda_handler_all_failed(self, mock_processor_class):
        """Test lambda handler when all messages fail"""
        mock_processor = Mock()
        mock_processor_class.return_value = mock_processor
        
        mock_processor.monitor_and_adjust.return_value = {'current_queue_size': 10}
        mock_processor.process_batch.return_value = {
            'total': 2,
            'successful': 0,
            'failed': 2,
            'deleted': 0
        }
        
        event = {
            'Records': [
                {'Body': '{"job_id": "job-1", "request_data": {}}'},
                {'Body': '{"job_id": "job-2", "request_data": {}}'}
            ]
        }
        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response['statusCode'] == 500
        body = json.loads(response['body'])
        assert body['message'] == 'All messages failed to process'
    
    @patch('async_external_api_handler.queue_processor.QueueProcessor')
    def test_lambda_handler_exception(self, mock_processor_class):
        """Test lambda handler with unexpected exception"""
        mock_processor_class.side_effect = Exception("Unexpected error")
        
        event = {'Records': []}
        context = Mock()
        
        response = lambda_handler(event, context)
        
        assert response['statusCode'] == 500
        body = json.loads(response['body'])
        assert body['message'] == 'Internal server error'
        assert 'error' in body


class TestExternalApiError:
    """Test cases for ExternalApiError exception"""
    
    def test_external_api_error_creation(self):
        """Test ExternalApiError creation"""
        error = ExternalApiError("Test error")
        assert str(error) == "Test error"
        assert error.details == {}
    
    def test_external_api_error_with_details(self):
        """Test ExternalApiError with details"""
        details = {"status_code": 500, "response": "Internal error"}
        error = ExternalApiError("Test error", details)
        assert str(error) == "Test error"
        assert error.details == details


if __name__ == '__main__':
    pytest.main([__file__])