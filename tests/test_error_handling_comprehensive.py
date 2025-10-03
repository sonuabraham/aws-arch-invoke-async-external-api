"""
Comprehensive error handling tests for the async external API handler.
Tests retry logic, dead letter queue processing, error notifications, and recovery mechanisms.
"""
import json
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone
from uuid import uuid4
import boto3
try:
    from moto import mock_sqs, mock_dynamodb, mock_sns, mock_s3
except ImportError:
    # Fallback for environments without moto
    def mock_sqs(func):
        return func
    def mock_dynamodb(func):
        return func
    def mock_sns(func):
        return func
    def mock_s3(func):
        return func
from botocore.exceptions import ClientError, BotoCoreError

from async_external_api_handler.error_handling import (
    ErrorType,
    ErrorSeverity,
    ErrorContext,
    RetryConfig,
    RetryHandler,
    ErrorClassifier,
    DeadLetterQueueProcessor,
    ErrorNotificationSystem,
    ErrorRecoverySystem,
    handle_error_with_retry
)
from async_external_api_handler.dlq_processor import EnhancedDLQProcessor, lambda_handler as dlq_lambda_handler
from async_external_api_handler.models.job_status import JobStatusEnum


class TestErrorClassification:
    """Test error classification functionality"""
    
    def test_classify_http_errors(self):
        """Test HTTP error classification"""
        test_cases = [
            (400, "Bad Request", ErrorType.VALIDATION, ErrorSeverity.MEDIUM),
            (401, "Unauthorized", ErrorType.AUTHENTICATION, ErrorSeverity.HIGH),
            (403, "Forbidden", ErrorType.AUTHORIZATION, ErrorSeverity.HIGH),
            (404, "Not Found", ErrorType.RESOURCE_NOT_FOUND, ErrorSeverity.MEDIUM),
            (429, "Too Many Requests", ErrorType.RATE_LIMIT, ErrorSeverity.MEDIUM),
            (500, "Internal Server Error", ErrorType.SERVICE_UNAVAILABLE, ErrorSeverity.HIGH),
            (502, "Bad Gateway", ErrorType.SERVICE_UNAVAILABLE, ErrorSeverity.HIGH),
            (503, "Service Unavailable", ErrorType.SERVICE_UNAVAILABLE, ErrorSeverity.HIGH),
        ]
        
        for status_code, response_body, expected_type, expected_severity in test_cases:
            error_context = ErrorClassifier.classify_http_error(status_code, response_body)
            
            assert error_context.error_type == expected_type
            assert error_context.severity == expected_severity
            assert str(status_code) in error_context.message or response_body in error_context.message
            assert error_context.details["status_code"] == status_code
    
    def test_classify_exceptions(self):
        """Test exception classification"""
        # Timeout errors
        timeout_error = TimeoutError("Request timed out")
        error_context = ErrorClassifier.classify_exception(timeout_error)
        assert error_context.error_type == ErrorType.TIMEOUT
        assert error_context.severity == ErrorSeverity.MEDIUM
        
        # Connection errors
        connection_error = ConnectionError("Connection failed")
        error_context = ErrorClassifier.classify_exception(connection_error)
        assert error_context.error_type == ErrorType.TRANSIENT
        assert error_context.severity == ErrorSeverity.MEDIUM
        
        # Validation errors
        validation_error = ValueError("Invalid input")
        error_context = ErrorClassifier.classify_exception(validation_error)
        assert error_context.error_type == ErrorType.VALIDATION
        assert error_context.severity == ErrorSeverity.MEDIUM
        
        # AWS throttling errors
        throttling_error = ClientError(
            error_response={'Error': {'Code': 'Throttling', 'Message': 'Rate exceeded'}},
            operation_name='PutItem'
        )
        error_context = ErrorClassifier.classify_exception(throttling_error)
        assert error_context.error_type == ErrorType.RATE_LIMIT
        assert error_context.severity == ErrorSeverity.MEDIUM
        
        # Unknown errors
        unknown_error = RuntimeError("Unknown error")
        error_context = ErrorClassifier.classify_exception(unknown_error)
        assert error_context.error_type == ErrorType.UNKNOWN
        assert error_context.severity == ErrorSeverity.MEDIUM


class TestRetryLogic:
    """Test retry logic with exponential backoff"""
    
    def test_retry_config_delay_calculation(self):
        """Test exponential backoff delay calculation"""
        config = RetryConfig(
            max_attempts=5,
            base_delay=1.0,
            max_delay=60.0,
            backoff_multiplier=2.0,
            jitter=False  # Disable jitter for predictable testing
        )
        
        # Test delay progression
        assert config.calculate_delay(0) == 0.0
        assert config.calculate_delay(1) == 1.0
        assert config.calculate_delay(2) == 2.0
        assert config.calculate_delay(3) == 4.0
        assert config.calculate_delay(4) == 8.0
        
        # Test max delay cap
        config_high_multiplier = RetryConfig(
            base_delay=10.0,
            max_delay=30.0,
            backoff_multiplier=5.0,
            jitter=False
        )
        assert config_high_multiplier.calculate_delay(3) == 30.0  # Capped at max_delay
    
    def test_retry_config_jitter(self):
        """Test jitter in delay calculation"""
        config = RetryConfig(
            base_delay=10.0,
            jitter=True
        )
        
        delays = [config.calculate_delay(2) for _ in range(10)]
        
        # All delays should be around 20.0 but with variation
        assert all(18.0 <= delay <= 22.0 for delay in delays)
        # Should have some variation (not all identical)
        assert len(set(delays)) > 1
    
    def test_should_retry_logic(self):
        """Test retry decision logic"""
        config = RetryConfig(
            max_attempts=3,
            retryable_errors=[ErrorType.TRANSIENT, ErrorType.TIMEOUT]
        )
        
        # Should retry transient errors within limit
        assert config.should_retry(ErrorType.TRANSIENT, 1) == True
        assert config.should_retry(ErrorType.TRANSIENT, 2) == True
        assert config.should_retry(ErrorType.TRANSIENT, 3) == False  # Exceeds max
        
        # Should not retry permanent errors
        assert config.should_retry(ErrorType.VALIDATION, 1) == False
        assert config.should_retry(ErrorType.AUTHENTICATION, 1) == False
    
    @patch('time.sleep')
    def test_retry_handler_success_after_failure(self, mock_sleep):
        """Test successful retry after initial failures"""
        config = RetryConfig(max_attempts=3, base_delay=1.0, jitter=False)
        handler = RetryHandler(config)
        
        # Mock function that fails twice then succeeds
        mock_func = Mock(side_effect=[
            ConnectionError("Connection failed"),
            TimeoutError("Timeout"),
            "success"
        ])
        
        result = handler.execute_with_retry(mock_func)
        
        assert result == "success"
        assert mock_func.call_count == 3
        assert mock_sleep.call_count == 2  # Two retries
    
    @patch('time.sleep')
    def test_retry_handler_exhausted_retries(self, mock_sleep):
        """Test retry exhaustion"""
        config = RetryConfig(max_attempts=2, base_delay=1.0, jitter=False)
        handler = RetryHandler(config)
        
        # Mock function that always fails
        mock_func = Mock(side_effect=ConnectionError("Always fails"))
        
        with pytest.raises(ConnectionError):
            handler.execute_with_retry(mock_func)
        
        assert mock_func.call_count == 2
        assert mock_sleep.call_count == 1  # One retry
    
    @patch('time.sleep')
    def test_retry_handler_non_retryable_error(self, mock_sleep):
        """Test non-retryable error handling"""
        config = RetryConfig(max_attempts=3)
        handler = RetryHandler(config)
        
        # Mock function that raises validation error (non-retryable)
        mock_func = Mock(side_effect=ValueError("Validation failed"))
        
        with pytest.raises(ValueError):
            handler.execute_with_retry(mock_func)
        
        assert mock_func.call_count == 1  # No retries
        assert mock_sleep.call_count == 0


class TestDeadLetterQueueProcessing:
    """Test dead letter queue processing"""
    
    @mock_sqs
    @mock_dynamodb
    def test_dlq_message_processing(self):
        """Test DLQ message processing logic"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        dlq_url = sqs.create_queue(QueueName='test-dlq')['QueueUrl']
        main_queue_url = sqs.create_queue(QueueName='test-main-queue')['QueueUrl']
        
        # Create DynamoDB table
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        processor = EnhancedDLQProcessor(dlq_url, main_queue_url, 'us-east-1')
        
        # Test message with transient error (should be requeued)
        transient_message = {
            'job_id': str(uuid4()),
            'request_data': {
                'external_api_url': 'https://api.example.com',
                'payload': {'data': 'test'}
            },
            'error': 'Connection timeout'
        }
        
        action = processor._determine_dlq_action(transient_message, 1)
        assert action == 'requeue'
        
        # Test message with validation error (should be archived)
        validation_message = {
            'job_id': str(uuid4()),
            'request_data': {
                'external_api_url': 'invalid-url',
                'payload': {'data': 'test'}
            },
            'error': 'Validation failed: invalid URL'
        }
        
        action = processor._determine_dlq_action(validation_message, 1)
        assert action == 'archive'
        
        # Test message with high receive count (should be archived)
        high_count_message = {
            'job_id': str(uuid4()),
            'request_data': {
                'external_api_url': 'https://api.example.com',
                'payload': {'data': 'test'}
            }
        }
        
        action = processor._determine_dlq_action(high_count_message, 10)
        assert action == 'archive'
    
    @mock_sqs
    def test_dlq_requeue_logic(self):
        """Test message requeuing logic"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        dlq_url = sqs.create_queue(QueueName='test-dlq')['QueueUrl']
        main_queue_url = sqs.create_queue(QueueName='test-main-queue')['QueueUrl']
        
        with patch('async_external_api_handler.dlq_processor.DynamoDBJobOperations'):
            processor = EnhancedDLQProcessor(dlq_url, main_queue_url, 'us-east-1')
            
            # Test requeue with low count
            message_body = {
                'job_id': str(uuid4()),
                'request_data': {'external_api_url': 'https://api.example.com'},
                'requeue_count': 1
            }
            
            processor._requeue_message(message_body)
            
            # Verify message was sent to main queue
            messages = sqs.receive_message(QueueUrl=main_queue_url).get('Messages', [])
            assert len(messages) == 1
            
            requeued_body = json.loads(messages[0]['Body'])
            assert requeued_body['requeue_count'] == 2
            assert 'requeued_at' in requeued_body
    
    @mock_s3
    def test_dlq_archiving(self):
        """Test message archiving to S3"""
        # Setup
        s3 = boto3.client('s3', region_name='us-east-1')
        bucket_name = 'test-archive-bucket'
        s3.create_bucket(Bucket=bucket_name)
        
        with patch.dict('os.environ', {'ARCHIVE_BUCKET': bucket_name}):
            with patch('async_external_api_handler.dlq_processor.DynamoDBJobOperations'):
                processor = EnhancedDLQProcessor('dlq-url', 'main-url', 'us-east-1')
                
                message_body = {
                    'job_id': str(uuid4()),
                    'request_data': {'external_api_url': 'https://api.example.com'},
                    'error': 'Permanent failure'
                }
                
                original_message = {'reason': 'test_archive'}
                
                processor._archive_message(message_body, original_message)
                
                # Verify message was archived to S3
                objects = s3.list_objects_v2(Bucket=bucket_name)
                assert objects['KeyCount'] == 1
                
                # Verify archive content
                key = objects['Contents'][0]['Key']
                obj = s3.get_object(Bucket=bucket_name, Key=key)
                archive_data = json.loads(obj['Body'].read())
                
                assert archive_data['job_id'] == message_body['job_id']
                assert archive_data['message_body'] == message_body
                assert 'archived_at' in archive_data


class TestErrorNotifications:
    """Test error notification system"""
    
    @mock_sns
    def test_sns_notification_sending(self):
        """Test SNS notification sending"""
        # Setup
        sns = boto3.client('sns', region_name='us-east-1')
        topic_response = sns.create_topic(Name='test-error-notifications')
        topic_arn = topic_response['TopicArn']
        
        notification_system = ErrorNotificationSystem(topic_arn, 'us-east-1')
        
        # Create high severity error
        error_context = ErrorContext(
            error_type=ErrorType.SERVICE_UNAVAILABLE,
            severity=ErrorSeverity.HIGH,
            message="Test high severity error",
            details={"component": "test"},
            job_id=str(uuid4()),
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        # Send notification
        result = notification_system.send_error_notification(error_context)
        assert result == True
        
        # Test low severity error (should not send notification)
        low_severity_error = ErrorContext(
            error_type=ErrorType.VALIDATION,
            severity=ErrorSeverity.LOW,
            message="Test low severity error",
            details={},
            timestamp=datetime.now(timezone.utc)
        )
        
        result = notification_system.send_error_notification(low_severity_error)
        assert result == True  # Returns True but doesn't send notification
    
    def test_notification_message_creation(self):
        """Test notification message formatting"""
        notification_system = ErrorNotificationSystem()
        
        error_context = ErrorContext(
            error_type=ErrorType.TIMEOUT,
            severity=ErrorSeverity.CRITICAL,
            message="Critical timeout error",
            details={"timeout_seconds": 30},
            job_id=str(uuid4()),
            component="APIClient",
            timestamp=datetime.now(timezone.utc),
            retry_count=3,
            max_retries=3
        )
        
        notification = notification_system._create_notification_message(error_context)
        
        assert notification["alert_type"] == "AsyncExternalApiHandler Error"
        assert notification["severity"] == "critical"
        assert notification["error_type"] == "timeout"
        assert notification["message"] == "Critical timeout error"
        assert notification["job_id"] == error_context.job_id
        assert notification["component"] == "APIClient"
        assert notification["retry_count"] == 3
        assert notification["max_retries"] == 3
        assert "timestamp" in notification
        assert notification["details"] == {"timeout_seconds": 30}


class TestErrorRecoverySystem:
    """Test comprehensive error recovery system"""
    
    @mock_sqs
    @mock_dynamodb
    def test_transient_error_recovery(self):
        """Test recovery from transient errors"""
        # Setup AWS resources
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-recovery-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        # Initialize recovery system
        recovery_system = ErrorRecoverySystem(
            dynamodb_table_name='AsyncJobTokens',
            sqs_queue_url=queue_url,
            region_name='us-east-1'
        )
        
        # Create error context
        error_context = ErrorContext(
            error_type=ErrorType.TRANSIENT,
            severity=ErrorSeverity.MEDIUM,
            message="Connection timeout",
            details={"timeout_seconds": 30},
            job_id=str(uuid4()),
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        # Job data
        job_data = {
            'job_id': error_context.job_id,
            'request_data': {'external_api_url': 'https://api.example.com'},
            'requeue_count': 0
        }
        
        # Attempt recovery
        result = recovery_system.recover_from_error(error_context, job_data)
        
        # Should requeue for transient error
        assert result['success'] == True
        assert result['action'] == 'requeued'
        assert 'delay_seconds' in result
        assert result['requeue_count'] == 1
        
        # Verify message was requeued
        messages = sqs.receive_message(QueueUrl=queue_url).get('Messages', [])
        assert len(messages) == 1
        
        requeued_body = json.loads(messages[0]['Body'])
        assert requeued_body['requeue_count'] == 1
        assert requeued_body['requeue_reason'] == 'transient_error'
    
    @mock_sqs
    @mock_dynamodb
    def test_permanent_error_recovery(self):
        """Test recovery from permanent errors"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-recovery-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        # Add job to table
        job_id = str(uuid4())
        table.put_item(Item={
            'jobId': job_id,
            'status': 'PROCESSING',
            'created_at': datetime.now(timezone.utc).isoformat()
        })
        
        recovery_system = ErrorRecoverySystem(
            dynamodb_table_name='AsyncJobTokens',
            sqs_queue_url=queue_url,
            region_name='us-east-1'
        )
        
        # Create validation error context
        error_context = ErrorContext(
            error_type=ErrorType.VALIDATION,
            severity=ErrorSeverity.MEDIUM,
            message="Invalid request format",
            details={"validation_errors": ["missing required field"]},
            job_id=job_id,
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        job_data = {
            'job_id': job_id,
            'request_data': {'invalid': 'data'}
        }
        
        # Attempt recovery
        result = recovery_system.recover_from_error(error_context, job_data)
        
        # Should mark as failed for validation error
        assert result['success'] == False
        assert result['action'] == 'marked_failed'
        assert result['reason'] == 'validation_error'
        
        # Verify job was marked as failed in DynamoDB
        response = table.get_item(Key={'jobId': job_id})
        item = response['Item']
        assert item['status'] == 'FAILED'
        assert 'error_details' in item
    
    @mock_sqs
    @mock_dynamodb
    def test_rate_limit_error_recovery(self):
        """Test recovery from rate limit errors"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-recovery-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        recovery_system = ErrorRecoverySystem(
            dynamodb_table_name='AsyncJobTokens',
            sqs_queue_url=queue_url,
            region_name='us-east-1'
        )
        
        # Create rate limit error context
        error_context = ErrorContext(
            error_type=ErrorType.RATE_LIMIT,
            severity=ErrorSeverity.MEDIUM,
            message="Rate limit exceeded",
            details={"status_code": 429},
            job_id=str(uuid4()),
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        job_data = {
            'job_id': error_context.job_id,
            'request_data': {'external_api_url': 'https://api.example.com'}
        }
        
        # Attempt recovery
        result = recovery_system.recover_from_error(error_context, job_data)
        
        # Should requeue with longer delay for rate limit
        assert result['success'] == True
        assert result['action'] == 'requeued_rate_limit'
        assert result['delay_seconds'] == 600  # 10 minutes
    
    @mock_sqs
    @mock_dynamodb
    def test_exhausted_retries_recovery(self):
        """Test recovery when retries are exhausted"""
        # Setup
        sqs = boto3.client('sqs', region_name='us-east-1')
        queue_url = sqs.create_queue(QueueName='test-recovery-queue')['QueueUrl']
        
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[{'AttributeName': 'jobId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'jobId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        # Add job to table
        job_id = str(uuid4())
        table.put_item(Item={
            'jobId': job_id,
            'status': 'PROCESSING',
            'created_at': datetime.now(timezone.utc).isoformat()
        })
        
        recovery_system = ErrorRecoverySystem(
            dynamodb_table_name='AsyncJobTokens',
            sqs_queue_url=queue_url,
            region_name='us-east-1'
        )
        
        # Create transient error with high requeue count
        error_context = ErrorContext(
            error_type=ErrorType.TRANSIENT,
            severity=ErrorSeverity.MEDIUM,
            message="Connection failed",
            details={},
            job_id=job_id,
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        job_data = {
            'job_id': job_id,
            'request_data': {'external_api_url': 'https://api.example.com'},
            'requeue_count': 5  # Exceeds max requeues
        }
        
        # Attempt recovery
        result = recovery_system.recover_from_error(error_context, job_data)
        
        # Should mark as failed when retries exhausted
        assert result['success'] == False
        assert result['action'] == 'marked_failed'
        assert result['reason'] == 'permanent_error'


class TestIntegratedErrorHandling:
    """Test integrated error handling across components"""
    
    @patch('time.sleep')
    def test_handle_error_with_retry_function(self, mock_sleep):
        """Test the convenience error handling function"""
        # Mock notification system
        mock_notification = Mock()
        
        # Test successful retry
        mock_func = Mock(side_effect=[ConnectionError("Failed"), "success"])
        
        result = handle_error_with_retry(
            mock_func,
            "arg1", "arg2",
            retry_config=RetryConfig(max_attempts=3, base_delay=0.1, jitter=False),
            notification_system=mock_notification,
            job_id="test-job",
            component="TestComponent",
            kwarg1="value1"
        )
        
        assert result == "success"
        assert mock_func.call_count == 2
        mock_func.assert_called_with("arg1", "arg2", kwarg1="value1")
    
    @patch('time.sleep')
    def test_handle_error_with_retry_exhausted(self, mock_sleep):
        """Test error handling with exhausted retries"""
        mock_notification = Mock()
        
        # Test retry exhaustion with notification
        mock_func = Mock(side_effect=ConnectionError("Always fails"))
        
        with pytest.raises(ConnectionError):
            handle_error_with_retry(
                mock_func,
                retry_config=RetryConfig(max_attempts=2, base_delay=0.1, jitter=False),
                notification_system=mock_notification,
                job_id="test-job",
                component="TestComponent"
            )
        
        # Verify notification was sent
        mock_notification.send_error_notification.assert_called_once()
        
        # Verify error context
        call_args = mock_notification.send_error_notification.call_args[0][0]
        assert call_args.job_id == "test-job"
        assert call_args.component == "TestComponent"
        assert call_args.error_type == ErrorType.TRANSIENT


class TestDLQLambdaHandler:
    """Test DLQ Lambda handler"""
    
    @mock_sqs
    @mock_dynamodb
    def test_dlq_lambda_handler_success(self):
        """Test successful DLQ Lambda execution"""
        # Setup environment
        with patch.dict('os.environ', {
            'DLQ_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-dlq',
            'MAIN_QUEUE_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-main',
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'AWS_REGION': 'us-east-1'
        }):
            # Mock the processor
            with patch('async_external_api_handler.dlq_processor.EnhancedDLQProcessor') as mock_processor_class:
                mock_processor = Mock()
                mock_processor.process_dlq_messages.return_value = {
                    'processed': 5,
                    'requeued': 3,
                    'archived': 2,
                    'errors': 0
                }
                mock_processor_class.return_value = mock_processor
                
                # Create test event
                event = {
                    'Records': [
                        {'messageId': '1', 'body': '{"job_id": "test1"}'},
                        {'messageId': '2', 'body': '{"job_id": "test2"}'}
                    ]
                }
                
                # Mock context
                context = Mock()
                context.function_name = 'test-dlq-processor'
                context.aws_request_id = 'test-request-id'
                
                # Execute handler
                response = dlq_lambda_handler(event, context)
                
                # Verify response
                assert response['statusCode'] == 200
                body = json.loads(response['body'])
                assert body['message'] == "DLQ processing completed successfully"
                assert body['stats']['processed'] == 5
                assert body['stats']['requeued'] == 3
                assert body['stats']['archived'] == 2
    
    def test_dlq_lambda_handler_missing_env(self):
        """Test DLQ Lambda handler with missing environment variables"""
        # Clear environment
        with patch.dict('os.environ', {}, clear=True):
            event = {'Records': []}
            context = Mock()
            
            response = dlq_lambda_handler(event, context)
            
            assert response['statusCode'] == 500
            body = json.loads(response['body'])
            assert "DLQ_URL environment variable is required" in body['error']
    
    @mock_sqs
    @mock_dynamodb
    def test_dlq_lambda_handler_processing_errors(self):
        """Test DLQ Lambda handler with processing errors"""
        with patch.dict('os.environ', {
            'DLQ_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-dlq',
            'MAIN_QUEUE_URL': 'https://sqs.us-east-1.amazonaws.com/123456789012/test-main',
            'DYNAMODB_TABLE_NAME': 'AsyncJobTokens',
            'AWS_REGION': 'us-east-1'
        }):
            with patch('async_external_api_handler.dlq_processor.EnhancedDLQProcessor') as mock_processor_class:
                mock_processor = Mock()
                mock_processor.process_dlq_messages.return_value = {
                    'processed': 3,
                    'requeued': 1,
                    'archived': 1,
                    'errors': 1
                }
                mock_processor_class.return_value = mock_processor
                
                event = {'Records': [{'messageId': '1'}]}
                context = Mock()
                
                response = dlq_lambda_handler(event, context)
                
                assert response['statusCode'] == 207  # Multi-status
                body = json.loads(response['body'])
                assert "partial success" in body['message'].lower()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])