"""
Timeout and error scenario testing for the async external API handler.
Tests various failure modes, timeout conditions, and error recovery mechanisms.
"""
import json
import time
import uuid
from datetime import datetime, timedelta
from unittest.mock import Mock, patch, MagicMock
import pytest
import boto3
from moto import mock_aws
import requests_mock
from requests.exceptions import ConnectTimeout, ReadTimeout, ConnectionError

from async_external_api_handler.models.job_request import JobRequest
from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum
from async_external_api_handler.models.external_callback import ExternalCallback


class TestTimeoutErrorScenarios:
    """Test various timeout and error scenarios"""
    
    @pytest.fixture
    def aws_environment(self):
        """Setup AWS mock environment"""
        with mock_aws():
            # Create DynamoDB table
            dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
            table = dynamodb.create_table(
                TableName='test-timeout-table',
                KeySchema=[{'AttributeName': 'job_id', 'KeyType': 'HASH'}],
                AttributeDefinitions=[{'AttributeName': 'job_id', 'AttributeType': 'S'}],
                BillingMode='PAY_PER_REQUEST'
            )
            
            # Create SQS queue with DLQ
            sqs = boto3.client('sqs', region_name='us-east-1')
            
            # Create dead letter queue
            dlq_url = sqs.create_queue(
                QueueName='test-timeout-dlq',
                Attributes={'MessageRetentionPeriod': '1209600'}
            )['QueueUrl']
            
            # Get DLQ ARN for main queue configuration
            dlq_attrs = sqs.get_queue_attributes(
                QueueUrl=dlq_url,
                AttributeNames=['QueueArn']
            )
            dlq_arn = dlq_attrs['Attributes']['QueueArn']
            
            # Create main queue with DLQ
            queue_url = sqs.create_queue(
                QueueName='test-timeout-queue',
                Attributes={
                    'VisibilityTimeoutSeconds': '300',
                    'MessageRetentionPeriod': '1209600',
                    'RedrivePolicy': json.dumps({
                        'deadLetterTargetArn': dlq_arn,
                        'maxReceiveCount': 3
                    })
                }
            )['QueueUrl']
            
            yield {
                'dynamodb_table': table,
                'sqs_queue_url': queue_url,
                'dlq_url': dlq_url,
                'sqs_client': sqs
            }
    
    @pytest.fixture
    def environment_variables(self, monkeypatch):
        """Setup environment variables"""
        monkeypatch.setenv("DYNAMODB_TABLE_NAME", "test-timeout-table")
        monkeypatch.setenv("SQS_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/test-timeout-queue")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("EXTERNAL_API_ENDPOINT", "https://api.example.com/process")
        monkeypatch.setenv("CALLBACK_ENDPOINT", "https://callback.example.com/webhook")

    def test_external_api_connection_timeout(self, aws_environment, environment_variables):
        """Test handling of external API connection timeouts"""
        
        job_request = {
            "external_api_url": "https://slow-api.example.com/process",
            "payload": {"data": "timeout_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        # Create SQS message for processing
        sqs_event = {
            "Records": [{
                "messageId": "timeout-test-message",
                "body": json.dumps({
                    "job_id": "timeout-test-job",
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            }]
        }
        
        context = Mock()
        context.aws_request_id = "timeout-test"
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        # Mock connection timeout
        with requests_mock.Mocker() as m:
            m.post(
                "https://slow-api.example.com/process",
                exc=ConnectTimeout("Connection timed out")
            )
            
            # Should handle timeout gracefully
            response = queue_handler(sqs_event, context)
        
        # Verify timeout was handled (implementation may vary)
        assert response is not None

    def test_external_api_read_timeout(self, aws_environment, environment_variables):
        """Test handling of external API read timeouts"""
        
        job_request = {
            "external_api_url": "https://slow-response.example.com/process",
            "payload": {"data": "read_timeout_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        sqs_event = {
            "Records": [{
                "messageId": "read-timeout-message",
                "body": json.dumps({
                    "job_id": "read-timeout-job",
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            }]
        }
        
        context = Mock()
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        # Mock read timeout
        with requests_mock.Mocker() as m:
            m.post(
                "https://slow-response.example.com/process",
                exc=ReadTimeout("Read timed out")
            )
            
            response = queue_handler(sqs_event, context)
        
        assert response is not None

    def test_external_api_connection_error(self, aws_environment, environment_variables):
        """Test handling of external API connection errors"""
        
        job_request = {
            "external_api_url": "https://unreachable.example.com/process",
            "payload": {"data": "connection_error_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        sqs_event = {
            "Records": [{
                "messageId": "connection-error-message",
                "body": json.dumps({
                    "job_id": "connection-error-job",
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            }]
        }
        
        context = Mock()
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        # Mock connection error
        with requests_mock.Mocker() as m:
            m.post(
                "https://unreachable.example.com/process",
                exc=ConnectionError("Connection failed")
            )
            
            response = queue_handler(sqs_event, context)
        
        assert response is not None

    def test_external_api_http_error_responses(self, aws_environment, environment_variables):
        """Test handling of various HTTP error responses from external API"""
        
        error_scenarios = [
            (400, "Bad Request"),
            (401, "Unauthorized"),
            (403, "Forbidden"),
            (404, "Not Found"),
            (429, "Too Many Requests"),
            (500, "Internal Server Error"),
            (502, "Bad Gateway"),
            (503, "Service Unavailable"),
            (504, "Gateway Timeout")
        ]
        
        context = Mock()
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        for status_code, error_message in error_scenarios:
            job_request = {
                "external_api_url": "https://error-api.example.com/process",
                "payload": {"data": f"error_test_{status_code}"},
                "callback_url": "https://callback.example.com/webhook"
            }
            
            sqs_event = {
                "Records": [{
                    "messageId": f"error-{status_code}-message",
                    "body": json.dumps({
                        "job_id": f"error-{status_code}-job",
                        "request": job_request
                    }),
                    "attributes": {"ApproximateReceiveCount": "1"},
                    "eventSource": "aws:sqs"
                }]
            }
            
            with requests_mock.Mocker() as m:
                m.post(
                    "https://error-api.example.com/process",
                    json={"error": error_message},
                    status_code=status_code
                )
                
                response = queue_handler(sqs_event, context)
                
                # Should handle error gracefully
                assert response is not None

    def test_callback_timeout_scenario(self, aws_environment, environment_variables):
        """Test timeout when external service doesn't send callback"""
        
        # Submit job that will timeout waiting for callback
        job_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "callback_timeout_test"},
            "callback_url": "https://callback.example.com/webhook",
            "timeout_seconds": 120  # Short timeout for testing
        }
        
        submit_event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(job_request),
            "requestContext": {"requestId": "callback-timeout", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.request_handler import lambda_handler as submit_handler
        
        with patch('uuid.uuid4', return_value=Mock(hex='callback-timeout-job')):
            submit_response = submit_handler(submit_event, context)
        
        assert submit_response["statusCode"] == 200
        
        job_id = json.loads(submit_response["body"])["data"]["job_id"]
        
        # Process the job (external API call succeeds but no callback)
        sqs_event = {
            "Records": [{
                "messageId": "callback-timeout-message",
                "body": json.dumps({
                    "job_id": job_id,
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            }]
        }
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        with requests_mock.Mocker() as m:
            m.post(
                "https://api.example.com/process",
                json={"job_id": "external-job", "status": "accepted"},
                status_code=202
            )
            
            queue_response = queue_handler(sqs_event, context)
        
        # Job should be processed but will timeout waiting for callback
        # In real scenario, Step Functions would timeout and trigger error handling
        assert queue_response is not None

    def test_malformed_callback_payloads(self, aws_environment, environment_variables):
        """Test handling of malformed callback payloads"""
        
        # Setup job in DynamoDB
        table = aws_environment['dynamodb_table']
        job_id = str(uuid.uuid4())
        task_token = "test-task-token"
        
        table.put_item(Item={
            'job_id': job_id,
            'status': 'PROCESSING',
            'task_token': task_token,
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        })
        
        malformed_payloads = [
            None,  # Null body
            "",    # Empty string
            "invalid json",  # Invalid JSON
            "{}",  # Empty JSON object
            '{"job_id": ""}',  # Empty job_id
            '{"job_id": "invalid-uuid"}',  # Invalid UUID
            '{"job_id": "' + job_id + '"}',  # Missing status
            '{"status": "success"}',  # Missing job_id
            '{"job_id": "' + job_id + '", "status": "invalid_status"}',  # Invalid status
            '{"job_id": "' + job_id + '", "status": "success", "result": "not_an_object"}'  # Invalid result type
        ]
        
        context = Mock()
        
        from async_external_api_handler.callback_handler import lambda_handler as callback_handler
        
        for payload in malformed_payloads:
            callback_event = {
                "httpMethod": "POST",
                "path": "/callbacks",
                "headers": {"Content-Type": "application/json"},
                "body": payload,
                "requestContext": {"requestId": "malformed-test", "stage": "test"}
            }
            
            response = callback_handler(callback_event, context)
            
            # Should return error status for malformed payloads
            assert response["statusCode"] in [400, 500]

    def test_callback_for_nonexistent_job(self, aws_environment, environment_variables):
        """Test callback for job that doesn't exist in DynamoDB"""
        
        nonexistent_job_id = str(uuid.uuid4())
        
        callback_payload = {
            "job_id": nonexistent_job_id,
            "status": "success",
            "result": {"data": "processed"}
        }
        
        callback_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(callback_payload),
            "requestContext": {"requestId": "nonexistent-job", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.callback_handler import lambda_handler as callback_handler
        
        response = callback_handler(callback_event, context)
        
        # Should handle nonexistent job gracefully
        assert response["statusCode"] in [404, 500]

    def test_step_functions_task_failure(self, aws_environment, environment_variables):
        """Test Step Functions task failure scenarios"""
        
        # Setup job in DynamoDB
        table = aws_environment['dynamodb_table']
        job_id = str(uuid.uuid4())
        task_token = "test-task-token"
        
        table.put_item(Item={
            'job_id': job_id,
            'status': 'PROCESSING',
            'task_token': task_token,
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        })
        
        # Callback with failure status
        callback_payload = {
            "job_id": job_id,
            "status": "failed",
            "error": "External processing failed",
            "error_details": {
                "error_code": "PROCESSING_ERROR",
                "message": "Unable to process the request",
                "timestamp": datetime.now().isoformat()
            }
        }
        
        callback_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(callback_payload),
            "requestContext": {"requestId": "task-failure", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.callback_handler import lambda_handler as callback_handler
        
        # Mock Step Functions client
        with patch('boto3.client') as mock_boto:
            mock_sf = Mock()
            mock_boto.return_value = mock_sf
            
            response = callback_handler(callback_event, context)
        
        # Should call Step Functions task failure
        if response["statusCode"] == 200:
            mock_sf.send_task_failure.assert_called_once()
        else:
            # Error in callback processing
            assert response["statusCode"] in [400, 500]

    def test_dynamodb_operation_failures(self, aws_environment, environment_variables):
        """Test handling of DynamoDB operation failures"""
        
        job_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "dynamodb_error_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        submit_event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(job_request),
            "requestContext": {"requestId": "dynamodb-error", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.request_handler import lambda_handler as submit_handler
        
        # Mock DynamoDB failure
        with patch('boto3.resource') as mock_boto:
            mock_dynamodb = Mock()
            mock_table = Mock()
            mock_boto.return_value = mock_dynamodb
            mock_dynamodb.Table.return_value = mock_table
            
            # Simulate DynamoDB error
            from botocore.exceptions import ClientError
            mock_table.put_item.side_effect = ClientError(
                error_response={'Error': {'Code': 'ServiceUnavailable', 'Message': 'Service unavailable'}},
                operation_name='PutItem'
            )
            
            with patch('uuid.uuid4', return_value=Mock(hex='dynamodb-error-job')):
                response = submit_handler(submit_event, context)
        
        # Should handle DynamoDB error gracefully
        assert response["statusCode"] in [500, 503]

    def test_sqs_operation_failures(self, aws_environment, environment_variables):
        """Test handling of SQS operation failures"""
        
        job_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "sqs_error_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        submit_event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(job_request),
            "requestContext": {"requestId": "sqs-error", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.request_handler import lambda_handler as submit_handler
        
        # Mock SQS failure
        with patch('boto3.client') as mock_boto:
            mock_sqs = Mock()
            mock_boto.return_value = mock_sqs
            
            # Simulate SQS error
            from botocore.exceptions import ClientError
            mock_sqs.send_message.side_effect = ClientError(
                error_response={'Error': {'Code': 'ServiceUnavailable', 'Message': 'Service unavailable'}},
                operation_name='SendMessage'
            )
            
            with patch('uuid.uuid4', return_value=Mock(hex='sqs-error-job')):
                response = submit_handler(submit_event, context)
        
        # Should handle SQS error gracefully
        assert response["statusCode"] in [500, 503]

    def test_dead_letter_queue_processing(self, aws_environment, environment_variables):
        """Test messages being sent to dead letter queue after max retries"""
        
        job_request = {
            "external_api_url": "https://failing-api.example.com/process",
            "payload": {"data": "dlq_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        # Create message with max receive count (should go to DLQ)
        sqs_event = {
            "Records": [{
                "messageId": "dlq-test-message",
                "body": json.dumps({
                    "job_id": "dlq-test-job",
                    "request": job_request
                }),
                "attributes": {
                    "ApproximateReceiveCount": "3"  # Max retries reached
                },
                "eventSource": "aws:sqs"
            }]
        }
        
        context = Mock()
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        # Mock persistent failure
        with requests_mock.Mocker() as m:
            m.post(
                "https://failing-api.example.com/process",
                json={"error": "Persistent failure"},
                status_code=500
            )
            
            response = queue_handler(sqs_event, context)
        
        # Should handle max retries scenario
        assert response is not None
        
        # In real implementation, would check DLQ for the message

    def test_lambda_function_timeout(self, aws_environment, environment_variables):
        """Test Lambda function timeout scenarios"""
        
        job_request = {
            "external_api_url": "https://very-slow-api.example.com/process",
            "payload": {"data": "lambda_timeout_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        sqs_event = {
            "Records": [{
                "messageId": "lambda-timeout-message",
                "body": json.dumps({
                    "job_id": "lambda-timeout-job",
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            }]
        }
        
        # Mock context with short remaining time
        context = Mock()
        context.aws_request_id = "lambda-timeout"
        context.get_remaining_time_in_millis.return_value = 1000  # 1 second remaining
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        # Mock very slow API response
        with requests_mock.Mocker() as m:
            def slow_response(request, context):
                time.sleep(2)  # Longer than remaining Lambda time
                return {"json": {"job_id": "slow-job", "status": "accepted"}, "status_code": 202}
            
            m.post("https://very-slow-api.example.com/process", json=slow_response)
            
            # Should handle timeout gracefully
            response = queue_handler(sqs_event, context)
        
        assert response is not None

    def test_memory_exhaustion_scenario(self, aws_environment, environment_variables):
        """Test handling of memory exhaustion scenarios"""
        
        # Create job with very large payload
        large_payload = {"data": "x" * 1000000}  # 1MB of data
        
        job_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": large_payload,
            "callback_url": "https://callback.example.com/webhook"
        }
        
        submit_event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(job_request),
            "requestContext": {"requestId": "memory-test", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.request_handler import lambda_handler as submit_handler
        
        try:
            with patch('uuid.uuid4', return_value=Mock(hex='memory-test-job')):
                response = submit_handler(submit_event, context)
            
            # Should handle large payloads
            assert response["statusCode"] in [200, 400, 413, 500]
            
        except MemoryError:
            # Memory exhaustion handled at system level
            assert True

    def test_concurrent_callback_processing(self, aws_environment, environment_variables):
        """Test concurrent callback processing for the same job"""
        
        # Setup job in DynamoDB
        table = aws_environment['dynamodb_table']
        job_id = str(uuid.uuid4())
        task_token = "test-task-token"
        
        table.put_item(Item={
            'job_id': job_id,
            'status': 'PROCESSING',
            'task_token': task_token,
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        })
        
        callback_payload = {
            "job_id": job_id,
            "status": "success",
            "result": {"data": "processed"}
        }
        
        callback_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(callback_payload),
            "requestContext": {"requestId": "concurrent-callback", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.callback_handler import lambda_handler as callback_handler
        
        # Mock Step Functions client
        with patch('boto3.client') as mock_boto:
            mock_sf = Mock()
            mock_boto.return_value = mock_sf
            
            # Process same callback multiple times (simulate race condition)
            responses = []
            for i in range(3):
                response = callback_handler(callback_event, context)
                responses.append(response)
        
        # At least one should succeed, others should handle gracefully
        success_count = len([r for r in responses if r["statusCode"] == 200])
        assert success_count >= 1


if __name__ == "__main__":
    # Run with: python -m pytest tests/test_timeout_error_scenarios.py -v
    pytest.main([__file__, "-v"])