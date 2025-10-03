"""
Unit tests for SQS operations and message handler utilities
"""
import json
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime
from botocore.exceptions import ClientError, BotoCoreError

from async_external_api_handler.sqs_operations import SQSMessageHandler, QueueMonitor
from async_external_api_handler.models.job_request import JobRequest


class TestSQSMessageHandler:
    """Test cases for SQSMessageHandler class"""

    @pytest.fixture
    def sqs_handler(self):
        """Create SQSMessageHandler instance for testing"""
        with patch('boto3.client'), \
             patch('async_external_api_handler.sqs_operations.logger'), \
             patch('async_external_api_handler.sqs_operations.metrics'):
            handler = SQSMessageHandler(
                queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/test-queue",
                region_name="us-east-1"
            )
            return handler

    @pytest.fixture
    def sample_job_request(self):
        """Create sample JobRequest for testing"""
        return JobRequest(
            external_api_url="https://api.example.com/process",
            payload={"data": "test"},
            callback_url="https://callback.example.com/webhook",
            timeout_seconds=3600,
            metadata={"source": "test"}
        )

    def test_send_job_request_success(self, sqs_handler, sample_job_request):
        """Test successful job request message sending"""
        # Mock SQS client response
        mock_response = {
            'MessageId': 'test-message-id-123',
            'MD5OfBody': 'test-md5-hash'
        }
        sqs_handler.sqs_client.send_message = Mock(return_value=mock_response)

        # Test sending message
        result = sqs_handler.send_job_request(sample_job_request, "test-job-123")

        # Assertions
        assert result is True
        sqs_handler.sqs_client.send_message.assert_called_once()
        
        # Verify call arguments
        call_args = sqs_handler.sqs_client.send_message.call_args
        assert call_args[1]['QueueUrl'] == sqs_handler.queue_url
        
        # Verify message body structure
        message_body = json.loads(call_args[1]['MessageBody'])
        assert message_body['job_id'] == "test-job-123"
        assert 'request_data' in message_body
        assert message_body['request_data']['external_api_url'] == "https://api.example.com/process"
        
        # Verify message attributes
        message_attrs = call_args[1]['MessageAttributes']
        assert message_attrs['JobId']['StringValue'] == "test-job-123"
        assert message_attrs['MessageType']['StringValue'] == "JobRequest"

    def test_send_job_request_client_error(self, sqs_handler, sample_job_request):
        """Test job request sending with ClientError"""
        # Mock SQS client to raise ClientError
        error_response = {'Error': {'Code': 'InvalidParameterValue', 'Message': 'Invalid queue URL'}}
        sqs_handler.sqs_client.send_message = Mock(
            side_effect=ClientError(error_response, 'SendMessage')
        )

        # Test sending message
        result = sqs_handler.send_job_request(sample_job_request, "test-job-123")

        # Assertions
        assert result is False
        sqs_handler.sqs_client.send_message.assert_called_once()

    def test_send_job_request_botocore_error(self, sqs_handler, sample_job_request):
        """Test job request sending with BotoCoreError"""
        # Mock SQS client to raise BotoCoreError
        sqs_handler.sqs_client.send_message = Mock(
            side_effect=BotoCoreError()
        )

        # Test sending message
        result = sqs_handler.send_job_request(sample_job_request, "test-job-123")

        # Assertions
        assert result is False
        sqs_handler.sqs_client.send_message.assert_called_once()

    def test_receive_messages_success(self, sqs_handler):
        """Test successful message receiving"""
        # Mock SQS client response
        mock_messages = [
            {
                'MessageId': 'msg-1',
                'ReceiptHandle': 'receipt-1',
                'Body': json.dumps({'job_id': 'job-1', 'data': 'test1'}),
                'MessageAttributes': {
                    'JobId': {'StringValue': 'job-1', 'DataType': 'String'}
                }
            },
            {
                'MessageId': 'msg-2',
                'ReceiptHandle': 'receipt-2',
                'Body': json.dumps({'job_id': 'job-2', 'data': 'test2'}),
                'MessageAttributes': {
                    'JobId': {'StringValue': 'job-2', 'DataType': 'String'}
                }
            }
        ]
        mock_response = {'Messages': mock_messages}
        sqs_handler.sqs_client.receive_message = Mock(return_value=mock_response)

        # Test receiving messages
        messages = sqs_handler.receive_messages(max_messages=5, wait_time=10)

        # Assertions
        assert len(messages) == 2
        assert messages[0]['MessageId'] == 'msg-1'
        assert messages[1]['MessageId'] == 'msg-2'
        
        # Verify call arguments
        call_args = sqs_handler.sqs_client.receive_message.call_args
        assert call_args[1]['QueueUrl'] == sqs_handler.queue_url
        assert call_args[1]['MaxNumberOfMessages'] == 5
        assert call_args[1]['WaitTimeSeconds'] == 10

    def test_receive_messages_no_messages(self, sqs_handler):
        """Test receiving messages when queue is empty"""
        # Mock SQS client response with no messages
        mock_response = {}
        sqs_handler.sqs_client.receive_message = Mock(return_value=mock_response)

        # Test receiving messages
        messages = sqs_handler.receive_messages()

        # Assertions
        assert len(messages) == 0
        sqs_handler.sqs_client.receive_message.assert_called_once()

    def test_receive_messages_max_limit(self, sqs_handler):
        """Test that max_messages is capped at 10"""
        sqs_handler.sqs_client.receive_message = Mock(return_value={})

        # Test with max_messages > 10
        sqs_handler.receive_messages(max_messages=15)

        # Verify that MaxNumberOfMessages is capped at 10
        call_args = sqs_handler.sqs_client.receive_message.call_args
        assert call_args[1]['MaxNumberOfMessages'] == 10

    def test_receive_messages_error(self, sqs_handler):
        """Test message receiving with error"""
        # Mock SQS client to raise ClientError
        error_response = {'Error': {'Code': 'QueueDoesNotExist', 'Message': 'Queue not found'}}
        sqs_handler.sqs_client.receive_message = Mock(
            side_effect=ClientError(error_response, 'ReceiveMessage')
        )

        # Test receiving messages
        messages = sqs_handler.receive_messages()

        # Assertions
        assert len(messages) == 0
        sqs_handler.sqs_client.receive_message.assert_called_once()

    def test_delete_message_success(self, sqs_handler):
        """Test successful message deletion"""
        # Mock SQS client
        sqs_handler.sqs_client.delete_message = Mock()

        # Test deleting message
        result = sqs_handler.delete_message("test-receipt-handle-123")

        # Assertions
        assert result is True
        sqs_handler.sqs_client.delete_message.assert_called_once_with(
            QueueUrl=sqs_handler.queue_url,
            ReceiptHandle="test-receipt-handle-123"
        )

    def test_delete_message_error(self, sqs_handler):
        """Test message deletion with error"""
        # Mock SQS client to raise ClientError
        error_response = {'Error': {'Code': 'ReceiptHandleIsInvalid', 'Message': 'Invalid receipt handle'}}
        sqs_handler.sqs_client.delete_message = Mock(
            side_effect=ClientError(error_response, 'DeleteMessage')
        )

        # Test deleting message
        result = sqs_handler.delete_message("invalid-receipt-handle")

        # Assertions
        assert result is False
        sqs_handler.sqs_client.delete_message.assert_called_once()

    def test_get_queue_attributes_success(self, sqs_handler):
        """Test successful queue attributes retrieval"""
        # Mock SQS client response
        mock_response = {
            'Attributes': {
                'ApproximateNumberOfMessages': '25',
                'ApproximateNumberOfMessagesNotVisible': '5',
                'ApproximateNumberOfMessagesDelayed': '0'
            }
        }
        sqs_handler.sqs_client.get_queue_attributes = Mock(return_value=mock_response)

        # Test getting queue attributes
        attributes = sqs_handler.get_queue_attributes()

        # Assertions
        assert attributes['ApproximateNumberOfMessages'] == 25
        assert attributes['ApproximateNumberOfMessagesNotVisible'] == 5
        assert attributes['ApproximateNumberOfMessagesDelayed'] == 0
        
        # Verify call arguments
        call_args = sqs_handler.sqs_client.get_queue_attributes.call_args
        assert call_args[1]['QueueUrl'] == sqs_handler.queue_url
        expected_attrs = [
            'ApproximateNumberOfMessages',
            'ApproximateNumberOfMessagesNotVisible',
            'ApproximateNumberOfMessagesDelayed'
        ]
        assert call_args[1]['AttributeNames'] == expected_attrs

    def test_get_queue_attributes_error(self, sqs_handler):
        """Test queue attributes retrieval with error"""
        # Mock SQS client to raise ClientError
        error_response = {'Error': {'Code': 'QueueDoesNotExist', 'Message': 'Queue not found'}}
        sqs_handler.sqs_client.get_queue_attributes = Mock(
            side_effect=ClientError(error_response, 'GetQueueAttributes')
        )

        # Test getting queue attributes
        attributes = sqs_handler.get_queue_attributes()

        # Assertions
        assert attributes == {}
        sqs_handler.sqs_client.get_queue_attributes.assert_called_once()

    def test_publish_queue_metrics_success(self, sqs_handler):
        """Test successful queue metrics publishing"""
        # Mock get_queue_attributes to return test data
        sqs_handler.get_queue_attributes = Mock(return_value={
            'ApproximateNumberOfMessages': 10,
            'ApproximateNumberOfMessagesNotVisible': 2,
            'ApproximateNumberOfMessagesDelayed': 0
        })
        
        # Mock CloudWatch client
        sqs_handler.cloudwatch.put_metric_data = Mock()

        # Test publishing metrics
        sqs_handler.publish_queue_metrics()

        # Assertions
        sqs_handler.cloudwatch.put_metric_data.assert_called_once()
        
        # Verify call arguments
        call_args = sqs_handler.cloudwatch.put_metric_data.call_args
        assert call_args[1]['Namespace'] == 'AsyncExternalApiHandler/SQS'
        
        metric_data = call_args[1]['MetricData']
        assert len(metric_data) == 3
        
        # Verify metric structure
        for metric in metric_data:
            assert 'MetricName' in metric
            assert 'Value' in metric
            assert 'Unit' in metric
            assert metric['Unit'] == 'Count'
            assert len(metric['Dimensions']) == 1
            assert metric['Dimensions'][0]['Name'] == 'QueueName'

    def test_publish_queue_metrics_no_attributes(self, sqs_handler):
        """Test queue metrics publishing when no attributes available"""
        # Mock get_queue_attributes to return empty dict
        sqs_handler.get_queue_attributes = Mock(return_value={})
        
        # Mock CloudWatch client
        sqs_handler.cloudwatch.put_metric_data = Mock()

        # Test publishing metrics
        sqs_handler.publish_queue_metrics()

        # Assertions - should not call put_metric_data when no attributes
        sqs_handler.cloudwatch.put_metric_data.assert_not_called()

    def test_publish_queue_metrics_error(self, sqs_handler):
        """Test queue metrics publishing with CloudWatch error"""
        # Mock get_queue_attributes to return test data
        sqs_handler.get_queue_attributes = Mock(return_value={
            'ApproximateNumberOfMessages': 5
        })
        
        # Mock CloudWatch client to raise error
        error_response = {'Error': {'Code': 'InvalidParameterValue', 'Message': 'Invalid metric'}}
        sqs_handler.cloudwatch.put_metric_data = Mock(
            side_effect=ClientError(error_response, 'PutMetricData')
        )

        # Test publishing metrics - should not raise exception
        sqs_handler.publish_queue_metrics()

        # Assertions
        sqs_handler.cloudwatch.put_metric_data.assert_called_once()


class TestQueueMonitor:
    """Test cases for QueueMonitor class"""

    @pytest.fixture
    def queue_monitor(self):
        """Create QueueMonitor instance for testing"""
        with patch('boto3.client'), \
             patch('async_external_api_handler.sqs_operations.SQSMessageHandler'):
            monitor = QueueMonitor(
                queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/test-queue",
                region_name="us-east-1"
            )
            return monitor

    def test_get_scaling_recommendation_scale_up(self, queue_monitor):
        """Test scaling recommendation when queue size is high"""
        # Mock queue attributes for high queue size
        queue_monitor.sqs_handler.get_queue_attributes = Mock(return_value={
            'ApproximateNumberOfMessages': 1500
        })

        # Test scaling recommendation
        recommendation = queue_monitor.get_scaling_recommendation(max_queue_size=1000)

        # Assertions
        assert recommendation['current_queue_size'] == 1500
        assert recommendation['max_queue_size'] == 1000
        assert recommendation['scale_up'] is True
        assert recommendation['scale_down'] is False
        assert recommendation['recommended_batch_size'] == 10  # min(10, max(1, 1500 // 100))
        assert recommendation['recommended_concurrency'] == 3  # min(10, max(1, 1500 // 500))

    def test_get_scaling_recommendation_scale_down(self, queue_monitor):
        """Test scaling recommendation when queue size is low"""
        # Mock queue attributes for low queue size
        queue_monitor.sqs_handler.get_queue_attributes = Mock(return_value={
            'ApproximateNumberOfMessages': 50
        })

        # Test scaling recommendation with max_queue_size=1000 (50 < 1000 * 0.1 = 100)
        recommendation = queue_monitor.get_scaling_recommendation(max_queue_size=1000)

        # Assertions
        assert recommendation['current_queue_size'] == 50
        assert recommendation['scale_up'] is False
        assert recommendation['scale_down'] is True
        assert recommendation['recommended_batch_size'] == 1
        assert recommendation['recommended_concurrency'] == 1

    def test_get_scaling_recommendation_normal(self, queue_monitor):
        """Test scaling recommendation for normal queue size"""
        # Mock queue attributes for normal queue size
        queue_monitor.sqs_handler.get_queue_attributes = Mock(return_value={
            'ApproximateNumberOfMessages': 500
        })

        # Test scaling recommendation (500 is between 100 and 1000)
        recommendation = queue_monitor.get_scaling_recommendation(max_queue_size=1000)

        # Assertions
        assert recommendation['current_queue_size'] == 500
        assert recommendation['scale_up'] is False
        assert recommendation['scale_down'] is False
        assert recommendation['recommended_batch_size'] == 2  # min(5, max(1, 500 // 200))
        assert recommendation['recommended_concurrency'] == 1  # min(5, max(1, 500 // 1000))

    def test_get_scaling_recommendation_no_messages(self, queue_monitor):
        """Test scaling recommendation when queue is empty"""
        # Mock queue attributes for empty queue
        queue_monitor.sqs_handler.get_queue_attributes = Mock(return_value={
            'ApproximateNumberOfMessages': 0
        })

        # Test scaling recommendation
        recommendation = queue_monitor.get_scaling_recommendation(max_queue_size=1000)

        # Assertions
        assert recommendation['current_queue_size'] == 0
        assert recommendation['scale_up'] is False
        assert recommendation['scale_down'] is True
        assert recommendation['recommended_batch_size'] == 1
        assert recommendation['recommended_concurrency'] == 1

    def test_get_scaling_recommendation_missing_attributes(self, queue_monitor):
        """Test scaling recommendation when queue attributes are missing"""
        # Mock queue attributes with missing data
        queue_monitor.sqs_handler.get_queue_attributes = Mock(return_value={})

        # Test scaling recommendation
        recommendation = queue_monitor.get_scaling_recommendation(max_queue_size=1000)

        # Assertions - should default to 0 messages
        assert recommendation['current_queue_size'] == 0
        assert recommendation['scale_up'] is False
        assert recommendation['scale_down'] is True
        assert recommendation['recommended_batch_size'] == 1
        assert recommendation['recommended_concurrency'] == 1


if __name__ == '__main__':
    pytest.main([__file__])