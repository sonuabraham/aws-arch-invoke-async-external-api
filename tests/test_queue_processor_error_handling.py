"""
Tests for enhanced error handling in queue processor
"""
import json
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone
from uuid import uuid4
import boto3
try:
    from moto import mock_sqs, mock_dynamodb, mock_sns
except ImportError:
    # Fallback for environments without moto
    def mock_sqs(func):
        return func
    def mock_dynamodb(func):
        return func
    def mock_sns(func):
        return func
from botocore.exceptions import ClientError
import requests

from async_external_api_handler.queue_processor import (
    QueueProcessor, 
    ExternalApiClient, 
    ExternalApiError,
    RateLimiter,
    lambda_handler
)
from async_external_api_handler.error_handling import (
    ErrorType,
    ErrorSeverity,
    ErrorContext,
    RetryConfig,
    ErrorNotificationSystem
)
from async_external_api_handler.models.job_status import JobStatusEnum
from async_external_api_handler.models.job_request import JobRequest


class TestExternalApiClientErrorHandling:
    """Test error handling in external API client"""
    
    def test_timeout_error_handling(self):
        """Test timeout error classification and handling"""
        client = ExternalApiClient(timeout=1)
        
        with patch('requests.Session.post') as mock_post:
            mock_post.side_effect = requests.exceptions.Timeout("Request timed out")
            
            with pytest.raises(ExternalApiError) as exc_info:
                client.call_external_api("https://api.example.com", {"data": "test"})
            
            assert "timed out" in str(exc_info.value)
    
    def test_http_error_handling(self):
        """Test HTTP error classification and handling"""
        client = ExternalApiClient()
        
        with patch('requests.Session.post') as mock_post:
            # Mock 500 error response
            mock_response = Mock()
            mock_response.status_code = 500
            mock_response.raise_for_status.side_effect = requests.exceptions.HTTPError("500 Server Error")
            mock_response.json.return_value = {"error": "Internal server error"}
            mock_post.return_value = mock_response
            
            with pytest.raises(ExternalApiError) as exc_info:
                client.call_external_api("https://api.example.com", {"data": "test"})
            
            assert "HTTP error 500" in str(exc_info.value)
            assert exc_info.value.details["status_code"] == 500
    
    def test_connection_error_handling(self):
        """Test connection error handling"""
        client = ExternalApiClient()
        
        with patch('requests.Session.post') as mock_post:
            mock_post.side_effect = requests.exceptions.ConnectionError("Connection failed")
            
            with pytest.raises(ExternalApiError) as exc_info:
                client.call_external_api("https://api.example.com", {"data": "test"})
            
            assert "Request error" in str(exc_info.value)
    
    def test_successful_api_call_with_retry(self):
        """Test successful API call after initial failure"""
        client = ExternalApiClient()
        
        with patch('requests.Session.post') as mock_post:
            # First call fails, second succeeds
            mock_response_success = Mock()
            mock_response_success.status_code = 200
            mock_response_success.json.return_value = {"result": "success"}
            mock_response_success.raise_for_status.return_value = None
            mock_response_success.content = b'{"result": "success"}'
            
            mock_post.side_effect = [
                requests.exceptions.ConnectionError("Connection failed"),
                mock_response_success
            ]
            
            # The session should retry automatically due to HTTPAdapter configuration
            result = client.call_external_api("https://api.example.com", {"data": "test"})
            
            assert result["success"] == True
            assert result["status_code"] == 200
            assert result["data"]["result"] == "success"


class TestRateLimiterErrorHandling:
    """Test rate limiter functionality"""
    
    def test_rate_limiter_token_acquisition(self):
        """Test token bucket rate limiting"""
        limiter = RateLimiter(rate_per_second=2)
        
        # Should be able to acquire initial tokens
        assert limiter.acquire() == True
        assert limiter.acquire() == True
        
        # Should be rate limited after exhausting tokens
        assert limiter.acquire() == False
        
        # Wait time should be calculated correctly
        wait_time = limiter.wait_time()
        assert wait_time > 0
    
    def test_rate_limiter_token_replenishment(self):
        """Test token replenishment over time"""
        limiter = RateLimiter(rate_per_second=10)
        
        # Exhaust all tokens
        for _ in range(10):
            limiter.acquire()
        
        # Should be rate limited
        assert limiter.acquire() == False
        
        # Simulate time passage
        import time
        original_time = time.time
        with patch('time.time', return_value=original_time() + 1.0):
            # Should have replenished tokens
            assert limiter.acquire() == True


class TestQueueProcessorErrorHandling:
    """Test comprehensive error handling in queue processor"""
    
    @mock_sqs
    @mock_dynamodb
    @mock_sns
    def test_message_processing_with_retry_success(self):
        """Test successful message processing after retries"""
        # Setup AWS resources
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        sns = boto3.client('sns', region_name='us-east-1')
        topic_arn = sns.create_topic(Name='test-alerts')['TopicArn']
        
        # Setup environment
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': queue_url,
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'SNS_TOPIC_ARN': topic_arn,
            'AWS_REGION': 'us-east-1',
            'RATE_LIMIT_PER_SECOND': '10',
            'EXTERNAL_API_TIMEOUT': '30',
            'MAX_RETRY_ATTEMPTS': '3'
        }):
            processor = QueueProcessor()
            
            # Mock external API client to fail then succeed
            with patch.object(processor.api_client, 'call_external_api') as mock_api:
                mock_api.side_effect = [
                    requests.exceptions.ConnectionError("Connection failed"),
                    {
                        "success": True,
                        "status_code": 200,
                        "data": {"result": "success"},
                        "duration_ms": 150
                    }
                ]
                
                # Create test message
                job_id = str(uuid4())
                message = {
                    'MessageId': 'test-message-id',
                    'Body': json.dumps({
                        'job_id': job_id,
                        'request_data': {
                            'external_api_url': 'https://api.example.com',
                            'payload': {'data': 'test'},
                            'callback_url': 'https://callback.example.com'
                        }
                    }),
                    'ReceiptHandle': 'test-receipt-handle'
                }
                
                # Process message
                result = processor.process_message(message)
                
                # Should succeed after retry
                assert result == True
                
                # Verify API was called twice (initial failure + retry success)
                assert mock_api.call_count == 2
    
    @mock_sqs
    @mock_dynamodb
    @mock_sns
    def test_message_processing_with_exhausted_retries(self):
        """Test message processing with exhausted retries"""
        # Setup AWS resources
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        sns = boto3.client('sns', region_name='us-east-1')
        topic_arn = sns.create_topic(Name='test-alerts')['TopicArn']
        
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': queue_url,
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'SNS_TOPIC_ARN': topic_arn,
            'AWS_REGION': 'us-east-1',
            'MAX_RETRY_ATTEMPTS': '2'
        }):
            processor = QueueProcessor()
            
            # Mock external API client to always fail
            with patch.object(processor.api_client, 'call_external_api') as mock_api:
                mock_api.side_effect = ExternalApiError("Permanent failure", {"status_code": 400})
                
                # Create test message
                job_id = str(uuid4())
                message = {
                    'MessageId': 'test-message-id',
                    'Body': json.dumps({
                        'job_id': job_id,
                        'request_data': {
                            'external_api_url': 'https://api.example.com',
                            'payload': {'data': 'test'},
                            'callback_url': 'https://callback.example.com'
                        }
                    }),
                    'ReceiptHandle': 'test-receipt-handle'
                }
                
                # Process message
                result = processor.process_message(message)
                
                # Should fail after exhausting retries
                assert result == False
                
                # Verify retry attempts were made
                assert mock_api.call_count == processor.retry_config.max_attempts
    
    @mock_sqs
    @mock_dynamodb
    def test_rate_limiting_behavior(self):
        """Test rate limiting behavior in queue processor"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': queue_url,
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'RATE_LIMIT_PER_SECOND': '1',  # Very low rate limit
            'AWS_REGION': 'us-east-1'
        }):
            processor = QueueProcessor()
            
            # Exhaust rate limiter
            processor.rate_limiter.tokens = 0
            
            with patch.object(processor.api_client, 'call_external_api') as mock_api:
                with patch('time.sleep') as mock_sleep:
                    job_id = str(uuid4())
                    message = {
                        'MessageId': 'test-message-id',
                        'Body': json.dumps({
                            'job_id': job_id,
                            'request_data': {
                                'external_api_url': 'https://api.example.com',
                                'payload': {'data': 'test'},
                                'callback_url': 'https://callback.example.com'
                            }
                        }),
                        'ReceiptHandle': 'test-receipt-handle'
                    }
                    
                    # Should be rate limited initially
                    result = processor.process_message(message)
                    
                    # Should have attempted to wait for rate limit
                    mock_sleep.assert_called()
    
    @mock_sqs
    @mock_dynamodb
    @mock_sns
    def test_error_notification_on_failure(self):
        """Test error notifications are sent on failures"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        sns = boto3.client('sns', region_name='us-east-1')
        topic_arn = sns.create_topic(Name='test-alerts')['TopicArn']
        
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': queue_url,
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'SNS_TOPIC_ARN': topic_arn,
            'AWS_REGION': 'us-east-1',
            'MAX_RETRY_ATTEMPTS': '1'
        }):
            processor = QueueProcessor()
            
            # Mock notification system
            with patch.object(processor.notification_system, 'send_error_notification') as mock_notify:
                with patch.object(processor.api_client, 'call_external_api') as mock_api:
                    # Simulate high severity error
                    mock_api.side_effect = ExternalApiError("Service unavailable", {"status_code": 503})
                    
                    job_id = str(uuid4())
                    message = {
                        'MessageId': 'test-message-id',
                        'Body': json.dumps({
                            'job_id': job_id,
                            'request_data': {
                                'external_api_url': 'https://api.example.com',
                                'payload': {'data': 'test'},
                                'callback_url': 'https://callback.example.com'
                            }
                        }),
                        'ReceiptHandle': 'test-receipt-handle'
                    }
                    
                    # Process message
                    result = processor.process_message(message)
                    
                    # Should fail and send notification
                    assert result == False
                    mock_notify.assert_called_once()
                    
                    # Verify notification context
                    notification_context = mock_notify.call_args[0][0]
                    assert notification_context.job_id == job_id
                    assert notification_context.component == "QueueProcessor"


class TestLambdaHandlerErrorHandling:
    """Test Lambda handler error handling"""
    
    @mock_sqs
    @mock_dynamodb
    def test_lambda_handler_with_processing_errors(self):
        """Test Lambda handler with mixed success/failure"""
        # Setup
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-queue',
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'AWS_REGION': 'us-east-1'
        }):
            # Mock processor
            with patch('async_external_api_handler.queue_processor.QueueProcessor') as mock_processor_class:
                mock_processor = Mock()
                mock_processor.monitor_and_adjust.return_value = {"current_queue_size": 10}
                mock_processor.process_batch.return_value = {
                    "total": 3,
                    "successful": 2,
                    "failed": 1,
                    "deleted": 2
                }
                mock_processor.metrics_publisher.flush_metrics.return_value = None
                mock_processor_class.return_value = mock_processor
                
                # Create test event
                event = {
                    'Records': [
                        {'messageId': '1', 'body': '{"job_id": "test1"}'},
                        {'messageId': '2', 'body': '{"job_id": "test2"}'},
                        {'messageId': '3', 'body': '{"job_id": "test3"}'}
                    ]
                }
                
                # Mock context
                context = Mock()
                context.function_name = 'test-queue-processor'
                context.aws_request_id = 'test-request-id'
                
                # Execute handler
                response = lambda_handler(event, context)
                
                # Should return multi-status (207) for partial success
                assert response['statusCode'] == 207
                body = json.loads(response['body'])
                assert "partial success" in body['message'].lower()
                assert body['stats']['total'] == 3
                assert body['stats']['successful'] == 2
                assert body['stats']['failed'] == 1
    
    def test_lambda_handler_with_exception(self):
        """Test Lambda handler with unexpected exception"""
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-queue',
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'AWS_REGION': 'us-east-1'
        }):
            # Mock processor to raise exception
            with patch('async_external_api_handler.queue_processor.QueueProcessor') as mock_processor_class:
                mock_processor_class.side_effect = Exception("Unexpected error")
                
                event = {'Records': []}
                context = Mock()
                
                response = lambda_handler(event, context)
                
                assert response['statusCode'] == 500
                body = json.loads(response['body'])
                assert "Internal server error" in body['message']
                assert "Unexpected error" in body['error']
    
    def test_lambda_handler_no_records(self):
        """Test Lambda handler with no SQS records"""
        with patch.dict('os.environ', {
            'SQS_QUEUE_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-queue',
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'AWS_REGION': 'us-east-1'
        }):
            with patch('async_external_api_handler.queue_processor.QueueProcessor') as mock_processor_class:
                mock_processor = Mock()
                mock_processor.monitor_and_adjust.return_value = {"current_queue_size": 0}
                mock_processor_class.return_value = mock_processor
                
                event = {'Records': []}
                context = Mock()
                
                response = lambda_handler(event, context)
                
                assert response['statusCode'] == 200
                body = json.loads(response['body'])
                assert "No records to process" in body['message']


class TestCircuitBreakerPattern:
    """Test circuit breaker pattern for external API calls"""
    
    def test_circuit_breaker_functionality(self):
        """Test circuit breaker opens after consecutive failures"""
        # This would be implemented as an enhancement to the ExternalApiClient
        # For now, we test the concept with a mock implementation
        
        class MockCircuitBreaker:
            def __init__(self, failure_threshold=5, timeout=60):
                self.failure_threshold = failure_threshold
                self.timeout = timeout
                self.failure_count = 0
                self.last_failure_time = None
                self.state = 'CLOSED'  # CLOSED, OPEN, HALF_OPEN
            
            def call(self, func, *args, **kwargs):
                if self.state == 'OPEN':
                    if self._should_attempt_reset():
                        self.state = 'HALF_OPEN'
                    else:
                        raise Exception("Circuit breaker is OPEN")
                
                try:
                    result = func(*args, **kwargs)
                    self._on_success()
                    return result
                except Exception as e:
                    self._on_failure()
                    raise e
            
            def _on_success(self):
                self.failure_count = 0
                self.state = 'CLOSED'
            
            def _on_failure(self):
                self.failure_count += 1
                self.last_failure_time = datetime.now(timezone.utc)
                if self.failure_count >= self.failure_threshold:
                    self.state = 'OPEN'
            
            def _should_attempt_reset(self):
                if self.last_failure_time:
                    return (datetime.now(timezone.utc) - self.last_failure_time).seconds >= self.timeout
                return False
        
        # Test circuit breaker behavior
        circuit_breaker = MockCircuitBreaker(failure_threshold=3, timeout=60)
        
        def failing_function():
            raise Exception("API call failed")
        
        # Should allow calls initially
        assert circuit_breaker.state == 'CLOSED'
        
        # Fail multiple times to open circuit
        for i in range(3):
            with pytest.raises(Exception):
                circuit_breaker.call(failing_function)
        
        # Circuit should be open now
        assert circuit_breaker.state == 'OPEN'
        
        # Further calls should be rejected immediately
        with pytest.raises(Exception, match="Circuit breaker is OPEN"):
            circuit_breaker.call(failing_function)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])