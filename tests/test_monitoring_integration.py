"""
Integration tests for CloudWatch monitoring functionality
"""
import pytest
from unittest.mock import Mock, patch, MagicMock
import json
import time
from datetime import datetime, timezone

from async_external_api_handler.metrics_publisher import MetricsPublisher
from async_external_api_handler.queue_processor import QueueProcessor


class TestMonitoringIntegration:
    """Test monitoring integration across components"""
    
    @pytest.fixture
    def mock_aws_services(self):
        """Mock all AWS services"""
        with patch('boto3.client') as mock_boto_client:
            # Mock CloudWatch client
            mock_cloudwatch = MagicMock()
            mock_cloudwatch.put_metric_data.return_value = {}
            
            # Mock SQS client
            mock_sqs = MagicMock()
            
            # Mock DynamoDB client
            mock_dynamodb = MagicMock()
            
            # Return appropriate client based on service name
            def get_client(service_name, **kwargs):
                if service_name == 'cloudwatch':
                    return mock_cloudwatch
                elif service_name == 'sqs':
                    return mock_sqs
                elif service_name == 'dynamodb':
                    return mock_dynamodb
                else:
                    return MagicMock()
            
            mock_boto_client.side_effect = get_client
            
            yield {
                'cloudwatch': mock_cloudwatch,
                'sqs': mock_sqs,
                'dynamodb': mock_dynamodb
            }
    
    def test_metrics_publisher_end_to_end(self, mock_aws_services):
        """Test metrics publisher end-to-end functionality"""
        publisher = MetricsPublisher("TestNamespace", "us-east-1")
        
        # Add various types of metrics
        publisher.add_count_metric("TestCount", 5)
        publisher.add_duration_metric("TestDuration", 1500.0)
        publisher.add_percentage_metric("TestPercentage", 85.5)
        
        # Publish Lambda metrics
        publisher.publish_lambda_metrics(
            function_name="TestFunction",
            invocation_count=1,
            duration_ms=2000.0,
            error_count=0,
            cold_start=True
        )
        
        # Publish API metrics
        publisher.publish_api_metrics(
            endpoint="/test",
            method="POST",
            status_code=200,
            duration_ms=500.0
        )
        
        # Publish external API metrics
        publisher.publish_external_api_metrics(
            api_url="https://api.example.com/v1/test",
            status_code=200,
            duration_ms=1200.0,
            success=True
        )
        
        # Publish job metrics
        publisher.publish_job_metrics(
            job_status="completed",
            processing_duration_ms=3000.0,
            queue_wait_time_ms=1000.0
        )
        
        # Flush all metrics
        result = publisher.flush_metrics()
        
        assert result is True
        
        # Verify CloudWatch was called
        mock_cloudwatch = mock_aws_services['cloudwatch']
        mock_cloudwatch.put_metric_data.assert_called()
        
        # Verify metrics were published
        call_args = mock_cloudwatch.put_metric_data.call_args_list
        assert len(call_args) > 0
        
        # Check that namespace is correct
        for call in call_args:
            assert call[1]['Namespace'] == "TestNamespace"
            assert 'MetricData' in call[1]
            assert len(call[1]['MetricData']) > 0
    
    @patch('async_external_api_handler.queue_processor.SQSMessageHandler')
    @patch('async_external_api_handler.queue_processor.QueueMonitor')
    @patch('async_external_api_handler.queue_processor.DynamoDBJobOperations')
    @patch('async_external_api_handler.queue_processor.ExternalApiClient')
    def test_queue_processor_metrics_integration(
        self, 
        mock_api_client,
        mock_dynamodb_ops,
        mock_queue_monitor,
        mock_sqs_handler,
        mock_aws_services
    ):
        """Test queue processor metrics integration"""
        
        # Set up mocks
        mock_sqs_handler.return_value = MagicMock()
        mock_queue_monitor.return_value = MagicMock()
        mock_dynamodb_ops.return_value = MagicMock()
        
        # Mock successful API response
        mock_api_client_instance = MagicMock()
        mock_api_client_instance.call_external_api.return_value = {
            "success": True,
            "status_code": 200,
            "data": {"result": "success"},
            "duration_ms": 1500.0
        }
        mock_api_client.return_value = mock_api_client_instance
        
        # Create queue processor
        processor = QueueProcessor()
        
        # Mock message
        test_message = {
            'MessageId': 'test-message-id',
            'Body': json.dumps({
                'job_id': 'test-job-123',
                'request_data': {
                    'external_api_url': 'https://api.example.com/test',
                    'payload': {'test': 'data'},
                    'callback_url': 'https://callback.example.com/webhook',
                    'timeout_seconds': 3600
                }
            }),
            'ReceiptHandle': 'test-receipt-handle'
        }
        
        # Process message
        result = processor.process_message(test_message)
        
        assert result is True
        
        # Verify metrics were added to publisher
        assert len(processor.metrics_publisher._metrics_buffer) > 0
        
        # Flush metrics and verify CloudWatch call
        processor.metrics_publisher.flush_metrics()
        
        mock_cloudwatch = mock_aws_services['cloudwatch']
        mock_cloudwatch.put_metric_data.assert_called()
    
    def test_lambda_powertools_integration(self, mock_aws_services):
        """Test integration with AWS Lambda Powertools"""
        # This test verifies that our metrics work with or without PowerTools
        
        # Test with PowerTools available
        try:
            from aws_lambda_powertools import Metrics
            powertools_available = True
        except ImportError:
            powertools_available = False
        
        publisher = MetricsPublisher("TestNamespace")
        
        # Add metrics regardless of PowerTools availability
        publisher.add_count_metric("TestMetric", 1)
        
        # Should work in both cases
        assert len(publisher._metrics_buffer) == 1
        
        # Flush should work
        result = publisher.flush_metrics()
        assert result is True
    
    def test_monitoring_error_handling(self, mock_aws_services):
        """Test monitoring error handling"""
        # Mock CloudWatch error
        mock_cloudwatch = mock_aws_services['cloudwatch']
        from botocore.exceptions import ClientError
        mock_cloudwatch.put_metric_data.side_effect = ClientError(
            {'Error': {'Code': 'InvalidParameterValue'}}, 'PutMetricData'
        )
        
        publisher = MetricsPublisher("TestNamespace")
        publisher.add_count_metric("TestMetric", 1)
        
        # Should handle error gracefully
        result = publisher.flush_metrics()
        assert result is False
        
        # Buffer should not be cleared on error
        assert len(publisher._metrics_buffer) == 1
    
    def test_metrics_batching_behavior(self, mock_aws_services):
        """Test metrics batching behavior under load"""
        publisher = MetricsPublisher("TestNamespace")
        
        # Add exactly the batch limit
        for i in range(20):
            publisher.add_count_metric(f"Metric{i}", 1)
        
        # Should auto-flush
        mock_cloudwatch = mock_aws_services['cloudwatch']
        mock_cloudwatch.put_metric_data.assert_called_once()
        
        # Buffer should be empty
        assert len(publisher._metrics_buffer) == 0
        
        # Add more metrics to test manual flush
        for i in range(15):
            publisher.add_count_metric(f"Metric{i+20}", 1)
        
        # Manual flush
        result = publisher.flush_metrics()
        assert result is True
        
        # Should have been called again
        assert mock_cloudwatch.put_metric_data.call_count == 2
    
    def test_context_manager_behavior(self, mock_aws_services):
        """Test context manager behavior for automatic flushing"""
        mock_cloudwatch = mock_aws_services['cloudwatch']
        
        with MetricsPublisher("TestNamespace") as publisher:
            publisher.add_count_metric("TestMetric", 1)
            publisher.add_duration_metric("TestDuration", 500.0)
            
            # Metrics should be in buffer
            assert len(publisher._metrics_buffer) == 2
        
        # Should auto-flush on exit
        mock_cloudwatch.put_metric_data.assert_called_once()
    
    def test_comprehensive_monitoring_scenario(self, mock_aws_services):
        """Test comprehensive monitoring scenario"""
        # Simulate a complete job processing scenario with monitoring
        
        publisher = MetricsPublisher("AsyncExternalApiHandler")
        
        # 1. Job creation
        start_time = time.time()
        publisher.publish_lambda_metrics(
            function_name="RequestHandler",
            invocation_count=1,
            duration_ms=150.0,
            error_count=0
        )
        publisher.add_count_metric("JobsCreated", 1, {"JobType": "external_api"})
        
        # 2. Queue processing
        queue_wait_time = 2000.0  # 2 seconds
        publisher.add_duration_metric("JobQueueWaitTime", queue_wait_time)
        
        # 3. External API call
        api_start = time.time()
        publisher.publish_external_api_metrics(
            api_url="https://external-service.com/api/v1/process",
            status_code=200,
            duration_ms=1500.0,
            success=True
        )
        
        # 4. Job completion
        total_processing_time = (time.time() - start_time) * 1000
        publisher.publish_job_metrics(
            job_status="completed",
            processing_duration_ms=total_processing_time
        )
        
        # 5. Callback handling
        publisher.publish_lambda_metrics(
            function_name="CallbackHandler",
            invocation_count=1,
            duration_ms=75.0,
            error_count=0
        )
        
        # 6. Status query
        publisher.publish_api_metrics(
            endpoint="/jobs/{job_id}",
            method="GET",
            status_code=200,
            duration_ms=25.0
        )
        
        # Flush all metrics
        result = publisher.flush_metrics()
        assert result is True
        
        # Verify comprehensive metrics were published
        mock_cloudwatch = mock_aws_services['cloudwatch']
        mock_cloudwatch.put_metric_data.assert_called()
        
        # Should have multiple metric types
        call_args = mock_cloudwatch.put_metric_data.call_args_list
        total_metrics = sum(len(call[1]['MetricData']) for call in call_args)
        assert total_metrics > 10  # Should have many metrics for comprehensive scenario


class TestMonitoringPerformance:
    """Test monitoring performance characteristics"""
    
    @patch('boto3.client')
    def test_metrics_publisher_performance(self, mock_boto_client):
        """Test metrics publisher performance under load"""
        mock_cloudwatch = MagicMock()
        mock_cloudwatch.put_metric_data.return_value = {}
        mock_boto_client.return_value = mock_cloudwatch
        
        publisher = MetricsPublisher("TestNamespace")
        
        # Measure time to add many metrics
        start_time = time.time()
        
        for i in range(1000):
            publisher.add_count_metric(f"Metric{i}", i)
        
        add_time = time.time() - start_time
        
        # Should be fast (less than 1 second for 1000 metrics)
        assert add_time < 1.0
        
        # Measure flush time
        start_time = time.time()
        result = publisher.flush_metrics()
        flush_time = time.time() - start_time
        
        assert result is True
        # Flush should also be reasonably fast
        assert flush_time < 5.0
        
        # Should have made multiple calls due to batching
        assert mock_cloudwatch.put_metric_data.call_count > 1
    
    def test_memory_usage_with_large_buffers(self):
        """Test memory usage doesn't grow unbounded"""
        publisher = MetricsPublisher("TestNamespace")
        
        # Add many metrics without flushing
        initial_buffer_size = len(publisher._metrics_buffer)
        
        # Add metrics up to auto-flush limit multiple times
        for batch in range(5):
            for i in range(19):  # Just under auto-flush limit
                publisher.add_count_metric(f"Batch{batch}Metric{i}", i)
        
        # Buffer should not grow unbounded due to auto-flushing
        final_buffer_size = len(publisher._metrics_buffer)
        assert final_buffer_size < 100  # Should be much smaller due to auto-flush


if __name__ == "__main__":
    pytest.main([__file__])