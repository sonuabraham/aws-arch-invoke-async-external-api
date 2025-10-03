"""
Tests for CloudWatch metrics publisher
"""
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone
from botocore.exceptions import ClientError

from async_external_api_handler.metrics_publisher import (
    MetricsPublisher,
    get_metrics_publisher,
    publish_lambda_invocation,
    publish_api_request,
    publish_job_status
)


class TestMetricsPublisher:
    """Test MetricsPublisher class"""
    
    @pytest.fixture
    def mock_cloudwatch_client(self):
        """Mock CloudWatch client"""
        with patch('boto3.client') as mock_client:
            mock_cw = MagicMock()
            mock_client.return_value = mock_cw
            yield mock_cw
    
    @pytest.fixture
    def publisher(self, mock_cloudwatch_client):
        """Create MetricsPublisher instance"""
        return MetricsPublisher("TestNamespace", "us-east-1")
    
    def test_publisher_initialization(self, publisher):
        """Test publisher initialization"""
        assert publisher.namespace == "TestNamespace"
        assert publisher.region_name == "us-east-1"
        assert publisher._metrics_buffer == []
        assert publisher._max_buffer_size == 20
    
    def test_add_metric(self, publisher):
        """Test adding a metric to buffer"""
        publisher.add_metric("TestMetric", 42, "Count")
        
        assert len(publisher._metrics_buffer) == 1
        metric = publisher._metrics_buffer[0]
        assert metric['MetricName'] == "TestMetric"
        assert metric['Value'] == 42.0
        assert metric['Unit'] == "Count"
        assert 'Timestamp' in metric
    
    def test_add_metric_with_dimensions(self, publisher):
        """Test adding metric with dimensions"""
        dimensions = {"Service": "TestService", "Environment": "Test"}
        publisher.add_metric("TestMetric", 1, "Count", dimensions)
        
        metric = publisher._metrics_buffer[0]
        assert 'Dimensions' in metric
        assert len(metric['Dimensions']) == 2
        
        # Check dimensions are properly formatted
        dim_dict = {d['Name']: d['Value'] for d in metric['Dimensions']}
        assert dim_dict == dimensions
    
    def test_add_count_metric(self, publisher):
        """Test adding count metric"""
        publisher.add_count_metric("TestCount", 5)
        
        metric = publisher._metrics_buffer[0]
        assert metric['MetricName'] == "TestCount"
        assert metric['Value'] == 5.0
        assert metric['Unit'] == "Count"
    
    def test_add_duration_metric(self, publisher):
        """Test adding duration metric"""
        publisher.add_duration_metric("TestDuration", 1500.5)
        
        metric = publisher._metrics_buffer[0]
        assert metric['MetricName'] == "TestDuration"
        assert metric['Value'] == 1500.5
        assert metric['Unit'] == "Milliseconds"
    
    def test_add_percentage_metric(self, publisher):
        """Test adding percentage metric"""
        publisher.add_percentage_metric("TestPercentage", 85.7)
        
        metric = publisher._metrics_buffer[0]
        assert metric['MetricName'] == "TestPercentage"
        assert metric['Value'] == 85.7
        assert metric['Unit'] == "Percent"
    
    def test_add_size_metric(self, publisher):
        """Test adding size metric"""
        publisher.add_size_metric("TestSize", 2048)
        
        metric = publisher._metrics_buffer[0]
        assert metric['MetricName'] == "TestSize"
        assert metric['Value'] == 2048.0
        assert metric['Unit'] == "Bytes"
    
    def test_auto_flush_on_buffer_full(self, publisher, mock_cloudwatch_client):
        """Test auto-flush when buffer reaches max size"""
        # Add metrics up to buffer limit
        for i in range(20):
            publisher.add_metric(f"Metric{i}", i, "Count")
        
        # Buffer should be empty after auto-flush
        assert len(publisher._metrics_buffer) == 0
        
        # CloudWatch should have been called
        mock_cloudwatch_client.put_metric_data.assert_called_once()
    
    def test_flush_metrics_success(self, publisher, mock_cloudwatch_client):
        """Test successful metrics flush"""
        # Add some metrics
        publisher.add_metric("Metric1", 1, "Count")
        publisher.add_metric("Metric2", 2, "Count")
        
        # Mock successful response
        mock_cloudwatch_client.put_metric_data.return_value = {}
        
        # Flush metrics
        result = publisher.flush_metrics()
        
        assert result is True
        assert len(publisher._metrics_buffer) == 0
        mock_cloudwatch_client.put_metric_data.assert_called_once()
        
        # Check the call arguments
        call_args = mock_cloudwatch_client.put_metric_data.call_args
        assert call_args[1]['Namespace'] == "TestNamespace"
        assert len(call_args[1]['MetricData']) == 2
    
    def test_flush_metrics_client_error(self, publisher, mock_cloudwatch_client):
        """Test metrics flush with CloudWatch client error"""
        publisher.add_metric("Metric1", 1, "Count")
        
        # Mock client error
        mock_cloudwatch_client.put_metric_data.side_effect = ClientError(
            {'Error': {'Code': 'InvalidParameterValue'}}, 'PutMetricData'
        )
        
        result = publisher.flush_metrics()
        
        assert result is False
        # Buffer should not be cleared on error
        assert len(publisher._metrics_buffer) == 1
    
    def test_flush_empty_buffer(self, publisher, mock_cloudwatch_client):
        """Test flushing empty buffer"""
        result = publisher.flush_metrics()
        
        assert result is True
        mock_cloudwatch_client.put_metric_data.assert_not_called()
    
    def test_batch_splitting(self, publisher, mock_cloudwatch_client):
        """Test metrics are split into batches when exceeding CloudWatch limit"""
        mock_cloudwatch_client.put_metric_data.return_value = {}
        
        # Manually set up buffer to test batching without auto-flush
        publisher._metrics_buffer = [
            {'MetricName': f'Metric{i}', 'Value': i, 'Unit': 'Count', 'Timestamp': datetime.now(timezone.utc)} 
            for i in range(25)
        ]
        
        result = publisher.flush_metrics()
        
        assert result is True
        # Should be called twice (20 + 5)
        assert mock_cloudwatch_client.put_metric_data.call_count == 2
    
    def test_publish_lambda_metrics(self, publisher):
        """Test publishing Lambda function metrics"""
        publisher.publish_lambda_metrics(
            function_name="TestFunction",
            invocation_count=1,
            duration_ms=1500.0,
            error_count=0,
            cold_start=True
        )
        
        # Should have 3 metrics: invocations, duration, cold starts
        assert len(publisher._metrics_buffer) == 3
        
        metric_names = [m['MetricName'] for m in publisher._metrics_buffer]
        assert "LambdaInvocations" in metric_names
        assert "LambdaDuration" in metric_names
        assert "LambdaColdStarts" in metric_names
    
    def test_publish_api_metrics(self, publisher):
        """Test publishing API Gateway metrics"""
        publisher.publish_api_metrics(
            endpoint="/test",
            method="POST",
            status_code=200,
            duration_ms=250.0,
            request_size_bytes=1024,
            response_size_bytes=512
        )
        
        # Should have 4 metrics: requests, duration, request size, response size
        assert len(publisher._metrics_buffer) == 4
        
        metric_names = [m['MetricName'] for m in publisher._metrics_buffer]
        assert "ApiRequests" in metric_names
        assert "ApiDuration" in metric_names
        assert "ApiRequestSize" in metric_names
        assert "ApiResponseSize" in metric_names
    
    def test_publish_api_metrics_with_error(self, publisher):
        """Test publishing API metrics with error status"""
        publisher.publish_api_metrics(
            endpoint="/test",
            method="POST",
            status_code=500,
            duration_ms=250.0
        )
        
        # Should have 3 metrics: requests, duration, errors
        assert len(publisher._metrics_buffer) == 3
        
        metric_names = [m['MetricName'] for m in publisher._metrics_buffer]
        assert "ApiRequests" in metric_names
        assert "ApiDuration" in metric_names
        assert "ApiErrors" in metric_names
    
    def test_publish_external_api_metrics(self, publisher):
        """Test publishing external API metrics"""
        publisher.publish_external_api_metrics(
            api_url="https://api.example.com/v1/test",
            status_code=200,
            duration_ms=1200.0,
            success=True
        )
        
        # Should have 4 metrics: calls, duration, success, status codes
        assert len(publisher._metrics_buffer) == 4
        
        metric_names = [m['MetricName'] for m in publisher._metrics_buffer]
        assert "ExternalApiCalls" in metric_names
        assert "ExternalApiDuration" in metric_names
        assert "ExternalApiSuccess" in metric_names
        assert "ExternalApiStatusCodes" in metric_names
    
    def test_publish_external_api_metrics_with_failure(self, publisher):
        """Test publishing external API metrics with failure"""
        publisher.publish_external_api_metrics(
            api_url="https://api.example.com/v1/test",
            status_code=None,
            duration_ms=30000.0,
            success=False,
            error_type="Timeout"
        )
        
        # Should have 4 metrics: calls, duration, failures, errors by type
        assert len(publisher._metrics_buffer) == 4
        
        metric_names = [m['MetricName'] for m in publisher._metrics_buffer]
        assert "ExternalApiCalls" in metric_names
        assert "ExternalApiDuration" in metric_names
        assert "ExternalApiFailures" in metric_names
        assert "ExternalApiErrorsByType" in metric_names
    
    def test_publish_job_metrics(self, publisher):
        """Test publishing job processing metrics"""
        publisher.publish_job_metrics(
            job_status="completed",
            processing_duration_ms=5000.0,
            queue_wait_time_ms=2000.0
        )
        
        # Should have 3 metrics: jobs, processing duration, queue wait time
        assert len(publisher._metrics_buffer) == 3
        
        metric_names = [m['MetricName'] for m in publisher._metrics_buffer]
        assert "Jobs" in metric_names
        assert "JobProcessingDuration" in metric_names
        assert "JobQueueWaitTime" in metric_names
    
    def test_context_manager(self, publisher, mock_cloudwatch_client):
        """Test using publisher as context manager"""
        mock_cloudwatch_client.put_metric_data.return_value = {}
        
        with publisher as p:
            p.add_metric("TestMetric", 1, "Count")
        
        # Metrics should be flushed on exit
        mock_cloudwatch_client.put_metric_data.assert_called_once()


class TestConvenienceFunctions:
    """Test convenience functions"""
    
    @patch('async_external_api_handler.metrics_publisher.get_metrics_publisher')
    def test_publish_lambda_invocation(self, mock_get_publisher):
        """Test publish_lambda_invocation convenience function"""
        mock_publisher = Mock()
        mock_get_publisher.return_value = mock_publisher
        
        publish_lambda_invocation("TestFunction", 1500.0, True)
        
        mock_publisher.publish_lambda_metrics.assert_called_once_with(
            function_name="TestFunction",
            duration_ms=1500.0,
            error_count=0
        )
        mock_publisher.flush_metrics.assert_called_once()
    
    @patch('async_external_api_handler.metrics_publisher.get_metrics_publisher')
    def test_publish_api_request(self, mock_get_publisher):
        """Test publish_api_request convenience function"""
        mock_publisher = Mock()
        mock_get_publisher.return_value = mock_publisher
        
        publish_api_request("/test", "GET", 200, 250.0)
        
        mock_publisher.publish_api_metrics.assert_called_once_with(
            endpoint="/test",
            method="GET",
            status_code=200,
            duration_ms=250.0
        )
        mock_publisher.flush_metrics.assert_called_once()
    
    @patch('async_external_api_handler.metrics_publisher.get_metrics_publisher')
    def test_publish_job_status(self, mock_get_publisher):
        """Test publish_job_status convenience function"""
        mock_publisher = Mock()
        mock_get_publisher.return_value = mock_publisher
        
        publish_job_status("completed", 3000.0)
        
        mock_publisher.publish_job_metrics.assert_called_once_with(
            job_status="completed",
            processing_duration_ms=3000.0
        )
        mock_publisher.flush_metrics.assert_called_once()
    
    def test_get_metrics_publisher_singleton(self):
        """Test that get_metrics_publisher returns singleton"""
        publisher1 = get_metrics_publisher("TestNamespace")
        publisher2 = get_metrics_publisher("TestNamespace")
        
        # Should return the same instance
        assert publisher1 is publisher2


class TestMetricsPublisherEdgeCases:
    """Test edge cases and error conditions"""
    
    @pytest.fixture
    def publisher(self):
        """Create publisher without mocking CloudWatch"""
        with patch('boto3.client'):
            return MetricsPublisher("TestNamespace")
    
    def test_invalid_url_parsing(self, publisher):
        """Test external API metrics with invalid URL"""
        publisher.publish_external_api_metrics(
            api_url="not-a-valid-url",
            status_code=200,
            duration_ms=1000.0,
            success=True
        )
        
        # Should still work, using "unknown" as domain
        assert len(publisher._metrics_buffer) == 4
        
        # Check that domain dimension is set to "unknown"
        for metric in publisher._metrics_buffer:
            if 'Dimensions' in metric:
                for dim in metric['Dimensions']:
                    if dim['Name'] == 'ApiDomain':
                        assert dim['Value'] == "unknown"
    
    def test_metric_with_custom_timestamp(self, publisher):
        """Test adding metric with custom timestamp"""
        custom_time = datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        publisher.add_metric("TestMetric", 1, "Count", timestamp=custom_time)
        
        metric = publisher._metrics_buffer[0]
        assert metric['Timestamp'] == custom_time
    
    def test_large_metric_value(self, publisher):
        """Test adding metric with large value"""
        large_value = 1e10
        publisher.add_metric("LargeMetric", large_value, "Count")
        
        metric = publisher._metrics_buffer[0]
        assert metric['Value'] == large_value
    
    def test_zero_and_negative_values(self, publisher):
        """Test adding metrics with zero and negative values"""
        publisher.add_metric("ZeroMetric", 0, "Count")
        publisher.add_metric("NegativeMetric", -5.5, "Count")
        
        assert len(publisher._metrics_buffer) == 2
        assert publisher._metrics_buffer[0]['Value'] == 0.0
        assert publisher._metrics_buffer[1]['Value'] == -5.5


if __name__ == "__main__":
    pytest.main([__file__])