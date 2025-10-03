"""
CloudWatch Metrics Publisher for Async External API Handler
"""
import json
import logging
import time
from datetime import datetime, timezone
from typing import Dict, List, Any, Optional, Union
import boto3
from botocore.exceptions import ClientError

# Conditional imports for AWS Lambda Powertools
try:
    from aws_lambda_powertools import Logger, Metrics
    from aws_lambda_powertools.metrics import MetricUnit
    POWERTOOLS_AVAILABLE = True
except ImportError:
    POWERTOOLS_AVAILABLE = False
    
    # Fallback logging
    logging.basicConfig(level=logging.INFO)
    
    class MockLogger:
        def info(self, msg, **kwargs): logging.info(msg)
        def error(self, msg, **kwargs): logging.error(msg)
        def warning(self, msg, **kwargs): logging.warning(msg)
    
    class MockMetrics:
        def add_metric(self, **kwargs): pass
    
    class MockMetricUnit:
        Count = "Count"
        Milliseconds = "Milliseconds"
        Seconds = "Seconds"
        Percent = "Percent"
        Bytes = "Bytes"
    
    Logger = MockLogger
    Metrics = MockMetrics
    MetricUnit = MockMetricUnit


class MetricsPublisher:
    """
    CloudWatch metrics publisher with batching and error handling
    """
    
    def __init__(self, namespace: str, region_name: str = 'us-east-1'):
        """
        Initialize metrics publisher
        
        Args:
            namespace: CloudWatch namespace for metrics
            region_name: AWS region name
        """
        self.namespace = namespace
        self.region_name = region_name
        self._cloudwatch_client = None
        self._metrics_buffer = []
        self._max_buffer_size = 20  # CloudWatch limit
        
        if POWERTOOLS_AVAILABLE:
            self.logger = Logger(service="MetricsPublisher")
            self.powertools_metrics = Metrics(namespace=namespace)
        else:
            self.logger = Logger()
            self.powertools_metrics = Metrics()
    
    @property
    def cloudwatch_client(self):
        """Lazy initialization of CloudWatch client"""
        if self._cloudwatch_client is None:
            self._cloudwatch_client = boto3.client('cloudwatch', region_name=self.region_name)
        return self._cloudwatch_client
    
    def add_metric(
        self,
        metric_name: str,
        value: Union[int, float],
        unit: str = "Count",
        dimensions: Optional[Dict[str, str]] = None,
        timestamp: Optional[datetime] = None
    ) -> None:
        """
        Add a metric to the buffer
        
        Args:
            metric_name: Name of the metric
            value: Metric value
            unit: Metric unit (Count, Milliseconds, etc.)
            dimensions: Optional metric dimensions
            timestamp: Optional timestamp (defaults to now)
        """
        if timestamp is None:
            timestamp = datetime.now(timezone.utc)
        
        metric_data = {
            'MetricName': metric_name,
            'Value': float(value),
            'Unit': unit,
            'Timestamp': timestamp
        }
        
        if dimensions:
            metric_data['Dimensions'] = [
                {'Name': key, 'Value': value} for key, value in dimensions.items()
            ]
        
        self._metrics_buffer.append(metric_data)
        
        # Also add to PowerTools metrics if available
        if POWERTOOLS_AVAILABLE:
            self.powertools_metrics.add_metric(
                name=metric_name,
                unit=unit,
                value=value
            )
        
        # Auto-flush if buffer is full
        if len(self._metrics_buffer) >= self._max_buffer_size:
            self.flush_metrics()
    
    def add_count_metric(
        self,
        metric_name: str,
        count: int = 1,
        dimensions: Optional[Dict[str, str]] = None
    ) -> None:
        """
        Add a count metric
        
        Args:
            metric_name: Name of the metric
            count: Count value (default: 1)
            dimensions: Optional metric dimensions
        """
        self.add_metric(metric_name, count, "Count", dimensions)
    
    def add_duration_metric(
        self,
        metric_name: str,
        duration_ms: float,
        dimensions: Optional[Dict[str, str]] = None
    ) -> None:
        """
        Add a duration metric in milliseconds
        
        Args:
            metric_name: Name of the metric
            duration_ms: Duration in milliseconds
            dimensions: Optional metric dimensions
        """
        self.add_metric(metric_name, duration_ms, "Milliseconds", dimensions)
    
    def add_percentage_metric(
        self,
        metric_name: str,
        percentage: float,
        dimensions: Optional[Dict[str, str]] = None
    ) -> None:
        """
        Add a percentage metric
        
        Args:
            metric_name: Name of the metric
            percentage: Percentage value (0-100)
            dimensions: Optional metric dimensions
        """
        self.add_metric(metric_name, percentage, "Percent", dimensions)
    
    def add_size_metric(
        self,
        metric_name: str,
        size_bytes: int,
        dimensions: Optional[Dict[str, str]] = None
    ) -> None:
        """
        Add a size metric in bytes
        
        Args:
            metric_name: Name of the metric
            size_bytes: Size in bytes
            dimensions: Optional metric dimensions
        """
        self.add_metric(metric_name, size_bytes, "Bytes", dimensions)
    
    def flush_metrics(self) -> bool:
        """
        Flush all buffered metrics to CloudWatch
        
        Returns:
            bool: True if successful, False otherwise
        """
        if not self._metrics_buffer:
            return True
        
        try:
            # Split into batches if necessary
            batches = [
                self._metrics_buffer[i:i + self._max_buffer_size]
                for i in range(0, len(self._metrics_buffer), self._max_buffer_size)
            ]
            
            for batch in batches:
                self.cloudwatch_client.put_metric_data(
                    Namespace=self.namespace,
                    MetricData=batch
                )
            
            self.logger.info(f"Published {len(self._metrics_buffer)} metrics to CloudWatch", extra={
                "namespace": self.namespace,
                "metric_count": len(self._metrics_buffer)
            })
            
            # Clear buffer after successful publish
            self._metrics_buffer.clear()
            return True
            
        except ClientError as e:
            self.logger.error(f"Failed to publish metrics to CloudWatch: {e}", extra={
                "namespace": self.namespace,
                "error_code": e.response.get('Error', {}).get('Code'),
                "metric_count": len(self._metrics_buffer)
            })
            return False
        except Exception as e:
            self.logger.error(f"Unexpected error publishing metrics: {e}", extra={
                "namespace": self.namespace,
                "metric_count": len(self._metrics_buffer)
            })
            return False
    
    def publish_lambda_metrics(
        self,
        function_name: str,
        invocation_count: int = 1,
        duration_ms: Optional[float] = None,
        error_count: int = 0,
        cold_start: bool = False
    ) -> None:
        """
        Publish standard Lambda function metrics
        
        Args:
            function_name: Lambda function name
            invocation_count: Number of invocations
            duration_ms: Function duration in milliseconds
            error_count: Number of errors
            cold_start: Whether this was a cold start
        """
        dimensions = {"FunctionName": function_name}
        
        # Invocation count
        self.add_count_metric("LambdaInvocations", invocation_count, dimensions)
        
        # Duration
        if duration_ms is not None:
            self.add_duration_metric("LambdaDuration", duration_ms, dimensions)
        
        # Errors
        if error_count > 0:
            self.add_count_metric("LambdaErrors", error_count, dimensions)
        
        # Cold starts
        if cold_start:
            self.add_count_metric("LambdaColdStarts", 1, dimensions)
    
    def publish_api_metrics(
        self,
        endpoint: str,
        method: str,
        status_code: int,
        duration_ms: float,
        request_size_bytes: Optional[int] = None,
        response_size_bytes: Optional[int] = None
    ) -> None:
        """
        Publish API Gateway metrics
        
        Args:
            endpoint: API endpoint
            method: HTTP method
            status_code: HTTP status code
            duration_ms: Request duration in milliseconds
            request_size_bytes: Request size in bytes
            response_size_bytes: Response size in bytes
        """
        dimensions = {
            "Endpoint": endpoint,
            "Method": method,
            "StatusCode": str(status_code)
        }
        
        # Request count
        self.add_count_metric("ApiRequests", 1, dimensions)
        
        # Duration
        self.add_duration_metric("ApiDuration", duration_ms, dimensions)
        
        # Error count for non-2xx responses
        if status_code >= 400:
            error_dimensions = {"Endpoint": endpoint, "Method": method}
            self.add_count_metric("ApiErrors", 1, error_dimensions)
        
        # Request/response sizes
        if request_size_bytes is not None:
            self.add_size_metric("ApiRequestSize", request_size_bytes, dimensions)
        
        if response_size_bytes is not None:
            self.add_size_metric("ApiResponseSize", response_size_bytes, dimensions)
    
    def publish_external_api_metrics(
        self,
        api_url: str,
        status_code: Optional[int],
        duration_ms: float,
        success: bool,
        error_type: Optional[str] = None
    ) -> None:
        """
        Publish external API call metrics
        
        Args:
            api_url: External API URL (domain only for privacy)
            status_code: HTTP status code
            duration_ms: Request duration in milliseconds
            success: Whether the request was successful
            error_type: Type of error if failed
        """
        # Extract domain from URL for privacy
        try:
            from urllib.parse import urlparse
            domain = urlparse(api_url).netloc
            if not domain:  # Handle empty netloc for invalid URLs
                domain = "unknown"
        except Exception:
            domain = "unknown"
        
        dimensions = {"ApiDomain": domain}
        
        # Request count
        self.add_count_metric("ExternalApiCalls", 1, dimensions)
        
        # Duration
        self.add_duration_metric("ExternalApiDuration", duration_ms, dimensions)
        
        # Success/failure metrics
        if success:
            self.add_count_metric("ExternalApiSuccess", 1, dimensions)
        else:
            self.add_count_metric("ExternalApiFailures", 1, dimensions)
            
            if error_type:
                error_dimensions = {"ApiDomain": domain, "ErrorType": error_type}
                self.add_count_metric("ExternalApiErrorsByType", 1, error_dimensions)
        
        # Status code metrics
        if status_code is not None:
            status_dimensions = {"ApiDomain": domain, "StatusCode": str(status_code)}
            self.add_count_metric("ExternalApiStatusCodes", 1, status_dimensions)
    
    def publish_job_metrics(
        self,
        job_status: str,
        processing_duration_ms: Optional[float] = None,
        queue_wait_time_ms: Optional[float] = None
    ) -> None:
        """
        Publish job processing metrics
        
        Args:
            job_status: Job status (created, completed, failed, etc.)
            processing_duration_ms: Job processing duration
            queue_wait_time_ms: Time spent waiting in queue
        """
        dimensions = {"JobStatus": job_status}
        
        # Job count by status
        self.add_count_metric("Jobs", 1, dimensions)
        
        # Processing duration
        if processing_duration_ms is not None:
            self.add_duration_metric("JobProcessingDuration", processing_duration_ms, dimensions)
        
        # Queue wait time
        if queue_wait_time_ms is not None:
            self.add_duration_metric("JobQueueWaitTime", queue_wait_time_ms, dimensions)
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit - flush metrics"""
        self.flush_metrics()


# Singleton instance for easy access
_default_publisher = None

def get_metrics_publisher(namespace: str = "AsyncExternalApiHandler") -> MetricsPublisher:
    """
    Get default metrics publisher instance
    
    Args:
        namespace: CloudWatch namespace
        
    Returns:
        MetricsPublisher instance
    """
    global _default_publisher
    if _default_publisher is None:
        _default_publisher = MetricsPublisher(namespace)
    return _default_publisher


# Convenience functions for common metrics
def publish_lambda_invocation(function_name: str, duration_ms: float, success: bool = True):
    """Publish Lambda invocation metrics"""
    publisher = get_metrics_publisher()
    publisher.publish_lambda_metrics(
        function_name=function_name,
        duration_ms=duration_ms,
        error_count=0 if success else 1
    )
    publisher.flush_metrics()


def publish_api_request(endpoint: str, method: str, status_code: int, duration_ms: float):
    """Publish API request metrics"""
    publisher = get_metrics_publisher()
    publisher.publish_api_metrics(
        endpoint=endpoint,
        method=method,
        status_code=status_code,
        duration_ms=duration_ms
    )
    publisher.flush_metrics()


def publish_job_status(status: str, duration_ms: Optional[float] = None):
    """Publish job status metrics"""
    publisher = get_metrics_publisher()
    publisher.publish_job_metrics(
        job_status=status,
        processing_duration_ms=duration_ms
    )
    publisher.flush_metrics()