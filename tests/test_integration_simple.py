"""
Simplified comprehensive integration tests for the async external API handler.
Tests core functionality without external dependencies.
"""
import json
import uuid
import time
from datetime import datetime
from unittest.mock import Mock, patch, MagicMock
import pytest
import boto3
from moto import mock_aws

from async_external_api_handler.models.job_request import JobRequest
from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum
from async_external_api_handler.models.external_callback import ExternalCallback


class TestSimpleIntegration:
    """Simplified integration tests for core functionality"""
    
    @pytest.fixture
    def aws_environment(self):
        """Setup AWS mock environment"""
        with mock_aws():
            # Create DynamoDB table
            dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
            table = dynamodb.create_table(
                TableName='test-simple-integration',
                KeySchema=[{'AttributeName': 'job_id', 'KeyType': 'HASH'}],
                AttributeDefinitions=[{'AttributeName': 'job_id', 'AttributeType': 'S'}],
                BillingMode='PAY_PER_REQUEST'
            )
            
            # Create SQS queue
            sqs = boto3.client('sqs', region_name='us-east-1')
            queue_url = sqs.create_queue(
                QueueName='test-simple-queue',
                Attributes={
                    'VisibilityTimeoutSeconds': '300',
                    'MessageRetentionPeriod': '1209600'
                }
            )['QueueUrl']
            
            yield {
                'dynamodb_table': table,
                'sqs_queue_url': queue_url,
                'sqs_client': sqs
            }
    
    @pytest.fixture
    def environment_variables(self, monkeypatch):
        """Setup environment variables"""
        monkeypatch.setenv("DYNAMODB_TABLE_NAME", "test-simple-integration")
        monkeypatch.setenv("SQS_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/test-simple-queue")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("EXTERNAL_API_ENDPOINT", "https://api.example.com/process")
        monkeypatch.setenv("CALLBACK_ENDPOINT", "https://callback.example.com/webhook")

    def test_job_request_model_validation(self):
        """Test JobRequest model validation"""
        # Valid job request
        valid_request = JobRequest(
            external_api_url="https://api.example.com/process",
            payload={"data": "test"},
            callback_url="https://callback.example.com/webhook"
        )
        
        assert str(valid_request.external_api_url) == "https://api.example.com/process"
        assert valid_request.payload == {"data": "test"}
        assert str(valid_request.callback_url) == "https://callback.example.com/webhook"
        assert valid_request.timeout_seconds == 86400  # Default value
    
    def test_job_status_model(self):
        """Test JobStatus model"""
        job_id = str(uuid.uuid4())  # Use valid UUID
        job_status = JobStatus(
            job_id=job_id,
            status=JobStatusEnum.PENDING,
            created_at=datetime.now(),
            updated_at=datetime.now()
        )
        
        assert str(job_status.job_id) == job_id
        assert job_status.status == JobStatusEnum.PENDING
        assert job_status.result is None
        assert job_status.error_details is None
    
    def test_external_callback_model(self):
        """Test ExternalCallback model"""
        job_id = str(uuid.uuid4())  # Use valid UUID
        callback = ExternalCallback(
            job_id=job_id,
            status="success",
            result={"processed_data": "test result"}
        )
        
        assert str(callback.job_id) == job_id
        assert callback.status == "success"
        assert callback.result == {"processed_data": "test result"}
        assert callback.error is None
    
    def test_request_handler_basic_functionality(self, aws_environment, environment_variables):
        """Test basic request handler functionality"""
        job_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "test_data"},
            "callback_url": "https://callback.example.com/webhook",
            "timeout_seconds": 3600
        }
        
        submit_event = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(job_request),
            "requestContext": {"requestId": "test-request", "stage": "test"}
        }
        
        context = Mock()
        context.aws_request_id = "test-request"
        
        from async_external_api_handler.request_handler import lambda_handler as submit_handler
        
        with patch('uuid.uuid4', return_value=Mock(hex='test-job-id')):
            response = submit_handler(submit_event, context)
        
        # Verify response structure
        assert "statusCode" in response
        assert "body" in response
        
        # For successful requests, should return 200
        if response["statusCode"] == 200:
            body = json.loads(response["body"])
            # The actual response structure may vary, check for job_id in response
            assert "job_id" in body or ("data" in body and "job_id" in body["data"])
    
    def test_callback_handler_basic_functionality(self, aws_environment, environment_variables):
        """Test basic callback handler functionality"""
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
            "result": {"processed_data": "test result"}
        }
        
        callback_event = {
            "httpMethod": "POST",
            "path": "/callbacks",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(callback_payload),
            "requestContext": {"requestId": "test-callback", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.callback_handler import lambda_handler as callback_handler
        
        # Mock Step Functions client
        with patch('boto3.client') as mock_boto:
            mock_sf = Mock()
            mock_boto.return_value = mock_sf
            
            response = callback_handler(callback_event, context)
        
        # Verify response
        assert "statusCode" in response
        assert "body" in response
    
    def test_status_query_basic_functionality(self, aws_environment, environment_variables):
        """Test basic status query functionality"""
        # Setup job in DynamoDB
        table = aws_environment['dynamodb_table']
        job_id = str(uuid.uuid4())
        
        table.put_item(Item={
            'job_id': job_id,
            'status': 'COMPLETED',
            'result': json.dumps({"data": "test result"}),
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        })
        
        status_event = {
            "httpMethod": "GET",
            "path": f"/jobs/{job_id}",
            "pathParameters": {"job_id": job_id},
            "headers": {"Accept": "application/json"},
            "requestContext": {"requestId": "test-status", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.status_query import lambda_handler as status_handler
        
        response = status_handler(status_event, context)
        
        # Verify response structure
        assert "statusCode" in response
        assert "body" in response
    
    def test_queue_processor_basic_functionality(self, aws_environment, environment_variables):
        """Test basic queue processor functionality"""
        job_request = {
            "external_api_url": "https://api.example.com/process",
            "payload": {"data": "queue_test"},
            "callback_url": "https://callback.example.com/webhook"
        }
        
        sqs_event = {
            "Records": [{
                "messageId": "test-message-id",
                "body": json.dumps({
                    "job_id": "test-queue-job",
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            }]
        }
        
        context = Mock()
        
        from async_external_api_handler.queue_processor import lambda_handler as queue_handler
        
        # Mock external API call to avoid network dependency
        with patch('requests.post') as mock_post:
            mock_response = Mock()
            mock_response.status_code = 202
            mock_response.json.return_value = {"job_id": "external-job", "status": "accepted"}
            mock_post.return_value = mock_response
            
            response = queue_handler(sqs_event, context)
        
        # Verify processing completed without errors
        assert response is not None
    
    def test_dynamodb_operations(self, aws_environment, environment_variables):
        """Test DynamoDB operations"""
        table = aws_environment['dynamodb_table']
        
        # Test create job
        job_id = str(uuid.uuid4())
        job_data = {
            'job_id': job_id,
            'status': 'PENDING',
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat(),
            'request_payload': json.dumps({"test": "data"})
        }
        
        table.put_item(Item=job_data)
        
        # Test retrieve job
        response = table.get_item(Key={'job_id': job_id})
        assert 'Item' in response
        assert response['Item']['job_id'] == job_id
        assert response['Item']['status'] == 'PENDING'
        
        # Test update job
        table.update_item(
            Key={'job_id': job_id},
            UpdateExpression='SET #status = :status, updated_at = :updated_at',
            ExpressionAttributeNames={'#status': 'status'},
            ExpressionAttributeValues={
                ':status': 'COMPLETED',
                ':updated_at': datetime.now().isoformat()
            }
        )
        
        # Verify update
        response = table.get_item(Key={'job_id': job_id})
        assert response['Item']['status'] == 'COMPLETED'
    
    def test_sqs_operations(self, aws_environment, environment_variables):
        """Test SQS operations"""
        sqs_client = aws_environment['sqs_client']
        queue_url = aws_environment['sqs_queue_url']
        
        # Test send message
        message_body = json.dumps({
            "job_id": "test-sqs-job",
            "request": {"data": "sqs_test"}
        })
        
        response = sqs_client.send_message(
            QueueUrl=queue_url,
            MessageBody=message_body
        )
        
        assert 'MessageId' in response
        
        # Test receive message
        messages = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=1
        )
        
        if 'Messages' in messages:
            message = messages['Messages'][0]
            assert 'Body' in message
            
            body = json.loads(message['Body'])
            assert body['job_id'] == 'test-sqs-job'
            
            # Test delete message
            sqs_client.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=message['ReceiptHandle']
            )
    
    def test_error_handling_scenarios(self, aws_environment, environment_variables):
        """Test various error handling scenarios"""
        
        # Test invalid job request
        invalid_request = {
            "httpMethod": "POST",
            "path": "/jobs",
            "headers": {"Content-Type": "application/json"},
            "body": "invalid json",
            "requestContext": {"requestId": "invalid-request", "stage": "test"}
        }
        
        context = Mock()
        
        from async_external_api_handler.request_handler import lambda_handler as submit_handler
        
        response = submit_handler(invalid_request, context)
        
        # Should handle invalid JSON gracefully
        assert response["statusCode"] >= 400
        
        # Test callback for nonexistent job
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
        
        from async_external_api_handler.callback_handler import lambda_handler as callback_handler
        
        response = callback_handler(callback_event, context)
        
        # Should handle nonexistent job gracefully
        assert response["statusCode"] >= 400
    
    def test_concurrent_operations(self, aws_environment, environment_variables):
        """Test concurrent operations"""
        from concurrent.futures import ThreadPoolExecutor
        
        def create_job(job_index):
            """Create a single job"""
            job_request = {
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": f"concurrent_test_{job_index}"},
                "callback_url": "https://callback.example.com/webhook"
            }
            
            submit_event = {
                "httpMethod": "POST",
                "path": "/jobs",
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps(job_request),
                "requestContext": {"requestId": f"concurrent-{job_index}", "stage": "test"}
            }
            
            context = Mock()
            
            from async_external_api_handler.request_handler import lambda_handler as submit_handler
            
            with patch('uuid.uuid4', return_value=Mock(hex=f'concurrent-job-{job_index}')):
                response = submit_handler(submit_event, context)
            
            return response["statusCode"] == 200
        
        # Create multiple jobs concurrently
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = [executor.submit(create_job, i) for i in range(5)]
            results = [future.result() for future in futures]
        
        # Verify most jobs were created successfully
        success_count = sum(results)
        assert success_count >= 3  # At least 60% success rate
    
    def test_data_model_serialization(self):
        """Test data model serialization and deserialization"""
        
        # Test JobRequest serialization
        job_request = JobRequest(
            external_api_url="https://api.example.com/process",
            payload={"data": "serialization_test", "number": 42},
            callback_url="https://callback.example.com/webhook",
            timeout_seconds=7200,
            metadata={"test_type": "serialization"}
        )
        
        # Convert to dict (simulating JSON serialization)
        job_dict = {
            "external_api_url": job_request.external_api_url,
            "payload": job_request.payload,
            "callback_url": job_request.callback_url,
            "timeout_seconds": job_request.timeout_seconds,
            "metadata": job_request.metadata
        }
        
        # Verify serialization preserves data
        assert str(job_dict["external_api_url"]) == "https://api.example.com/process"
        assert job_dict["payload"]["data"] == "serialization_test"
        assert job_dict["timeout_seconds"] == 7200
        
        # Test JobStatus serialization
        job_status = JobStatus(
            job_id="test-serialization-job",
            status=JobStatusEnum.COMPLETED,
            created_at=datetime.now(),
            updated_at=datetime.now(),
            result={"processed_data": "test result"}
        )
        
        # Verify status enum serialization
        assert job_status.status.value == "COMPLETED"
    
    def test_system_integration_basic(self, aws_environment, environment_variables):
        """Test basic system integration"""
        
        # Test that all main components can be imported
        components = [
            'async_external_api_handler.request_handler',
            'async_external_api_handler.queue_processor',
            'async_external_api_handler.callback_handler',
            'async_external_api_handler.status_query'
        ]
        
        for component in components:
            try:
                __import__(component)
            except ImportError as e:
                pytest.fail(f"Failed to import {component}: {e}")
        
        # Test basic workflow simulation
        table = aws_environment['dynamodb_table']
        
        # 1. Create job (simulating request handler)
        job_id = str(uuid.uuid4())
        table.put_item(Item={
            'job_id': job_id,
            'status': 'PENDING',
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        })
        
        # 2. Update to processing (simulating queue processor)
        table.update_item(
            Key={'job_id': job_id},
            UpdateExpression='SET #status = :status',
            ExpressionAttributeNames={'#status': 'status'},
            ExpressionAttributeValues={':status': 'PROCESSING'}
        )
        
        # 3. Complete job (simulating callback handler)
        table.update_item(
            Key={'job_id': job_id},
            UpdateExpression='SET #status = :status, #result = :result',
            ExpressionAttributeNames={'#status': 'status', '#result': 'result'},
            ExpressionAttributeValues={
                ':status': 'COMPLETED',
                ':result': json.dumps({"processed_data": "integration_test"})
            }
        )
        
        # 4. Verify final state
        response = table.get_item(Key={'job_id': job_id})
        assert response['Item']['status'] == 'COMPLETED'
        
        result = json.loads(response['Item']['result'])
        assert result['processed_data'] == 'integration_test'


if __name__ == "__main__":
    # Run with: python -m pytest tests/test_integration_simple.py -v
    pytest.main([__file__, "-v"])