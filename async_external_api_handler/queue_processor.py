"""
Queue Processor Lambda Function for External API Calls
"""
import json
import os
import time
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone
import boto3
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from botocore.exceptions import ClientError
try:
    from aws_lambda_powertools import Logger, Metrics, Tracer
    from aws_lambda_powertools.metrics import MetricUnit
    from aws_lambda_powertools.utilities.typing import LambdaContext
    
    # Initialize AWS Lambda Powertools
    logger = Logger(service="QueueProcessor")
    metrics = Metrics(namespace="AsyncExternalApiHandler/QueueProcessor", service="QueueProcessor")
    tracer = Tracer(service="QueueProcessor")
    
    # Decorators for Lambda Powertools
    def capture_method(func):
        return tracer.capture_method(func)
    
    def capture_lambda_handler(func):
        return tracer.capture_lambda_handler(func)
    
    def inject_lambda_context(func):
        return logger.inject_lambda_context(log_event=True)(func)
    
    def log_metrics(func):
        return metrics.log_metrics(capture_cold_start_metric=True)(func)

except ImportError:
    # Fallback for testing environment
    import logging
    from typing import Any
    
    logger = logging.getLogger(__name__)
    
    class MockMetrics:
        def add_metric(self, name: str, unit: str, value: float):
            pass
    
    class MockMetricUnit:
        Count = "Count"
        Milliseconds = "Milliseconds"
    
    metrics = MockMetrics()
    MetricUnit = MockMetricUnit()
    
    # Mock context for testing
    class LambdaContext:
        def __init__(self):
            self.function_name = "test"
            self.function_version = "1"
            self.invoked_function_arn = "arn:aws:lambda:us-east-1:123456789012:function:test"
            self.memory_limit_in_mb = 128
            self.remaining_time_in_millis = 30000
            self.log_group_name = "/aws/lambda/test"
            self.log_stream_name = "test"
            self.aws_request_id = "test-request-id"
    
    # Mock decorators for testing
    def capture_method(func):
        return func
    
    def capture_lambda_handler(func):
        return func
    
    def inject_lambda_context(func):
        return func
    
    def log_metrics(func):
        return func

from .sqs_operations import SQSMessageHandler, QueueMonitor
from .dynamodb_operations import DynamoDBJobOperations
from .models.job_status import JobStatusEnum
from .models.job_request import JobRequest
from .metrics_publisher import MetricsPublisher
from .error_handling import (
    RetryHandler, 
    RetryConfig, 
    ErrorClassifier, 
    ErrorNotificationSystem,
    ErrorContext,
    ErrorType,
    ErrorSeverity,
    handle_error_with_retry
)

# Environment variables
DYNAMODB_TABLE_NAME = os.environ.get('DYNAMODB_TABLE_NAME', 'AsyncJobTokens')
SQS_QUEUE_URL = os.environ.get('SQS_QUEUE_URL')
RATE_LIMIT_PER_SECOND = int(os.environ.get('RATE_LIMIT_PER_SECOND', '10'))
MAX_QUEUE_SIZE = int(os.environ.get('MAX_QUEUE_SIZE', '1000'))
EXTERNAL_API_TIMEOUT = int(os.environ.get('EXTERNAL_API_TIMEOUT', '30'))
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')
MAX_RETRY_ATTEMPTS = int(os.environ.get('MAX_RETRY_ATTEMPTS', '3'))


class RateLimiter:
    """
    Token bucket rate limiter for external API calls
    """
    
    def __init__(self, rate_per_second: int):
        """
        Initialize rate limiter
        
        Args:
            rate_per_second: Maximum requests per second
        """
        self.rate_per_second = rate_per_second
        self.tokens = rate_per_second
        self.last_update = time.time()
        self.max_tokens = rate_per_second
    
    def acquire(self) -> bool:
        """
        Acquire a token for making a request
        
        Returns:
            bool: True if token acquired, False if rate limited
        """
        now = time.time()
        elapsed = now - self.last_update
        
        # Add tokens based on elapsed time
        self.tokens = min(self.max_tokens, self.tokens + elapsed * self.rate_per_second)
        self.last_update = now
        
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        
        return False
    
    def wait_time(self) -> float:
        """
        Calculate wait time until next token is available
        
        Returns:
            float: Wait time in seconds
        """
        if self.tokens >= 1:
            return 0.0
        
        return (1 - self.tokens) / self.rate_per_second


class CircuitBreaker:
    """
    Circuit breaker pattern implementation for external API calls
    """
    
    def __init__(self, failure_threshold: int = 5, recovery_timeout: int = 60, expected_exception: type = Exception):
        """
        Initialize circuit breaker
        
        Args:
            failure_threshold: Number of failures before opening circuit
            recovery_timeout: Seconds to wait before attempting recovery
            expected_exception: Exception type that triggers circuit breaker
        """
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.expected_exception = expected_exception
        
        self.failure_count = 0
        self.last_failure_time = None
        self.state = 'CLOSED'  # CLOSED, OPEN, HALF_OPEN
    
    def call(self, func, *args, **kwargs):
        """
        Execute function with circuit breaker protection
        
        Args:
            func: Function to execute
            *args: Function arguments
            **kwargs: Function keyword arguments
            
        Returns:
            Function result
            
        Raises:
            CircuitBreakerOpenError: If circuit is open
        """
        if self.state == 'OPEN':
            if self._should_attempt_reset():
                self.state = 'HALF_OPEN'
                logger.info("Circuit breaker transitioning to HALF_OPEN state")
            else:
                logger.warning("Circuit breaker is OPEN, rejecting call")
                raise CircuitBreakerOpenError(f"Circuit breaker is OPEN. Last failure: {self.last_failure_time}")
        
        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except self.expected_exception as e:
            self._on_failure()
            raise e
    
    def _on_success(self):
        """Handle successful call"""
        if self.state == 'HALF_OPEN':
            logger.info("Circuit breaker call succeeded, transitioning to CLOSED")
        
        self.failure_count = 0
        self.last_failure_time = None
        self.state = 'CLOSED'
    
    def _on_failure(self):
        """Handle failed call"""
        self.failure_count += 1
        self.last_failure_time = datetime.now(timezone.utc)
        
        if self.failure_count >= self.failure_threshold:
            self.state = 'OPEN'
            logger.error(f"Circuit breaker OPENED after {self.failure_count} failures")
        elif self.state == 'HALF_OPEN':
            self.state = 'OPEN'
            logger.warning("Circuit breaker returned to OPEN from HALF_OPEN after failure")
    
    def _should_attempt_reset(self) -> bool:
        """Check if circuit should attempt reset"""
        if self.last_failure_time:
            elapsed = (datetime.now(timezone.utc) - self.last_failure_time).total_seconds()
            return elapsed >= self.recovery_timeout
        return False
    
    def get_state(self) -> Dict[str, Any]:
        """Get current circuit breaker state"""
        return {
            "state": self.state,
            "failure_count": self.failure_count,
            "last_failure_time": self.last_failure_time.isoformat() if self.last_failure_time else None,
            "failure_threshold": self.failure_threshold,
            "recovery_timeout": self.recovery_timeout
        }


class CircuitBreakerOpenError(Exception):
    """Exception raised when circuit breaker is open"""
    pass


class ExternalApiClient:
    """
    HTTP client for calling external APIs with retry logic, error handling, and circuit breaker
    """
    
    def __init__(self, timeout: int = 30, circuit_breaker_enabled: bool = True):
        """
        Initialize external API client
        
        Args:
            timeout: Request timeout in seconds
            circuit_breaker_enabled: Whether to enable circuit breaker pattern
        """
        self.timeout = timeout
        self.session = requests.Session()
        
        # Configure retry strategy
        retry_strategy = Retry(
            total=3,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "PUT", "DELETE", "OPTIONS", "TRACE", "POST"],
            backoff_factor=1
        )
        
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        # Initialize circuit breaker
        if circuit_breaker_enabled:
            self.circuit_breaker = CircuitBreaker(
                failure_threshold=5,
                recovery_timeout=60,
                expected_exception=ExternalApiError
            )
        else:
            self.circuit_breaker = None
    
    @capture_method
    def call_external_api(self, url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """
        Make HTTP POST request to external API with circuit breaker protection
        
        Args:
            url: External API URL
            payload: Request payload
            headers: Optional HTTP headers
            
        Returns:
            Dict containing response data and metadata
            
        Raises:
            ExternalApiError: If API call fails
            CircuitBreakerOpenError: If circuit breaker is open
        """
        if self.circuit_breaker:
            return self.circuit_breaker.call(self._make_api_call, url, payload, headers)
        else:
            return self._make_api_call(url, payload, headers)
    
    def _make_api_call(self, url: str, payload: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """
        Internal method to make the actual API call
        
        Args:
            url: External API URL
            payload: Request payload
            headers: Optional HTTP headers
            
        Returns:
            Dict containing response data and metadata
            
        Raises:
            ExternalApiError: If API call fails
        """
        if headers is None:
            headers = {'Content-Type': 'application/json'}
        
        start_time = time.time()
        
        try:
            logger.info(f"Calling external API", extra={
                "url": url,
                "payload_size": len(json.dumps(payload)),
                "circuit_breaker_state": self.circuit_breaker.get_state() if self.circuit_breaker else None
            })
            
            response = self.session.post(
                url,
                json=payload,
                headers=headers,
                timeout=self.timeout
            )
            
            duration = time.time() - start_time
            
            # Log response details
            logger.info(f"External API response received", extra={
                "url": url,
                "status_code": response.status_code,
                "duration_ms": round(duration * 1000, 2),
                "response_size": len(response.content)
            })
            
            # Add metrics
            metrics.add_metric(name="ExternalApiCalls", unit=MetricUnit.Count, value=1)
            metrics.add_metric(name="ExternalApiDuration", unit=MetricUnit.Milliseconds, value=duration * 1000)
            
            # Add circuit breaker metrics
            if self.circuit_breaker:
                metrics.add_metric(name="CircuitBreakerCalls", unit=MetricUnit.Count, value=1)
                cb_state = self.circuit_breaker.get_state()
                metrics.add_metric(name="CircuitBreakerFailures", unit=MetricUnit.Count, value=cb_state["failure_count"])
            
            # Check if response is successful
            response.raise_for_status()
            
            try:
                response_data = response.json()
            except json.JSONDecodeError:
                response_data = {"raw_response": response.text}
            
            return {
                "success": True,
                "status_code": response.status_code,
                "data": response_data,
                "duration_ms": round(duration * 1000, 2)
            }
            
        except requests.exceptions.Timeout:
            duration = time.time() - start_time
            logger.error(f"External API timeout", extra={
                "url": url,
                "timeout": self.timeout,
                "duration_ms": round(duration * 1000, 2)
            })
            metrics.add_metric(name="ExternalApiTimeouts", unit=MetricUnit.Count, value=1)
            raise ExternalApiError(f"API call timed out after {self.timeout} seconds")
            
        except requests.exceptions.HTTPError as e:
            duration = time.time() - start_time
            logger.error(f"External API HTTP error", extra={
                "url": url,
                "status_code": e.response.status_code if e.response else None,
                "error": str(e),
                "duration_ms": round(duration * 1000, 2)
            })
            metrics.add_metric(name="ExternalApiHttpErrors", unit=MetricUnit.Count, value=1)
            
            error_details = {
                "status_code": e.response.status_code if e.response else None,
                "error_message": str(e)
            }
            
            if e.response:
                try:
                    error_details["response_body"] = e.response.json()
                except json.JSONDecodeError:
                    error_details["response_body"] = e.response.text
            
            raise ExternalApiError(f"HTTP error {e.response.status_code}: {str(e)}", error_details)
            
        except requests.exceptions.RequestException as e:
            duration = time.time() - start_time
            logger.error(f"External API request error", extra={
                "url": url,
                "error": str(e),
                "duration_ms": round(duration * 1000, 2)
            })
            metrics.add_metric(name="ExternalApiRequestErrors", unit=MetricUnit.Count, value=1)
            raise ExternalApiError(f"Request error: {str(e)}")
    
    def get_circuit_breaker_state(self) -> Optional[Dict[str, Any]]:
        """
        Get current circuit breaker state
        
        Returns:
            Circuit breaker state or None if not enabled
        """
        return self.circuit_breaker.get_state() if self.circuit_breaker else None


class QueueProcessor:
    """
    Main queue processor class that handles SQS messages and external API calls
    """
    
    def __init__(self):
        """Initialize queue processor with required services"""
        self.sqs_handler = SQSMessageHandler(SQS_QUEUE_URL, AWS_REGION)
        self.queue_monitor = QueueMonitor(SQS_QUEUE_URL, AWS_REGION)
        self.dynamodb_ops = DynamoDBJobOperations(DYNAMODB_TABLE_NAME, AWS_REGION)
        self.api_client = ExternalApiClient(EXTERNAL_API_TIMEOUT)
        self.rate_limiter = RateLimiter(RATE_LIMIT_PER_SECOND)
        self.metrics_publisher = MetricsPublisher("AsyncExternalApiHandler/QueueProcessor", AWS_REGION)
        
        # Initialize error handling components
        self.retry_config = RetryConfig(
            max_attempts=MAX_RETRY_ATTEMPTS,
            base_delay=1.0,
            max_delay=60.0,
            backoff_multiplier=2.0,
            jitter=True
        )
        self.retry_handler = RetryHandler(self.retry_config)
        self.notification_system = ErrorNotificationSystem(SNS_TOPIC_ARN, AWS_REGION)
    
    @capture_method
    def process_message(self, message: Dict[str, Any]) -> bool:
        """
        Process a single SQS message
        
        Args:
            message: SQS message dictionary
            
        Returns:
            bool: True if processed successfully, False otherwise
        """
        try:
            # Parse message body
            message_body = json.loads(message['Body'])
            job_id = message_body.get('job_id')
            request_data = message_body.get('request_data')
            
            if not job_id or not request_data:
                logger.error("Invalid message format", extra={
                    "message_id": message.get('MessageId'),
                    "body": message_body
                })
                return False
            
            logger.info(f"Processing job", extra={"job_id": job_id})
            
            # Update job status to processing
            self.dynamodb_ops.update_job_status(job_id, JobStatusEnum.PROCESSING)
            
            # Create JobRequest object for validation
            job_request = JobRequest(**request_data)
            
            # Apply rate limiting
            if not self.rate_limiter.acquire():
                wait_time = self.rate_limiter.wait_time()
                logger.info(f"Rate limited, waiting {wait_time:.2f} seconds", extra={
                    "job_id": job_id,
                    "wait_time": wait_time
                })
                time.sleep(wait_time)
                
                # Try to acquire token again
                if not self.rate_limiter.acquire():
                    logger.warning(f"Still rate limited after wait", extra={"job_id": job_id})
                    metrics.add_metric(name="RateLimitedRequests", unit=MetricUnit.Count, value=1)
                    return False
            
            # Call external API with retry logic and circuit breaker protection
            try:
                api_response = handle_error_with_retry(
                    self.api_client.call_external_api,
                    str(job_request.external_api_url),
                    job_request.payload,
                    retry_config=self.retry_config,
                    notification_system=self.notification_system,
                    job_id=job_id,
                    component="QueueProcessor"
                )
                
                logger.info(f"External API call successful", extra={
                    "job_id": job_id,
                    "status_code": api_response["status_code"],
                    "duration_ms": api_response["duration_ms"],
                    "circuit_breaker_state": self.api_client.get_circuit_breaker_state()
                })
                
                # Update job status to completed with result
                self.dynamodb_ops.update_job_status(
                    job_id,
                    JobStatusEnum.COMPLETED,
                    result=api_response
                )
                
                # Publish comprehensive metrics
                metrics.add_metric(name="JobsCompleted", unit=MetricUnit.Count, value=1)
                self.metrics_publisher.add_count_metric("JobsCompleted", 1, {"JobStatus": "completed"})
                self.metrics_publisher.add_duration_metric("JobProcessingDuration", api_response["duration_ms"])
                
                return True
                
            except CircuitBreakerOpenError as e:
                # Handle circuit breaker open state - don't retry, requeue for later
                logger.warning(f"Circuit breaker is open for job {job_id}, requeuing", extra={
                    "job_id": job_id,
                    "circuit_breaker_state": self.api_client.get_circuit_breaker_state()
                })
                
                # Update job status to queued for retry later
                self.dynamodb_ops.update_job_status(
                    job_id,
                    JobStatusEnum.QUEUED,
                    metadata={
                        "circuit_breaker_requeue": True,
                        "requeue_reason": "circuit_breaker_open",
                        "requeued_at": datetime.now(timezone.utc).isoformat()
                    }
                )
                
                # Requeue the message with delay
                self._requeue_message_with_delay(message_body, delay_seconds=300)  # 5 minute delay
                
                # Publish metrics
                metrics.add_metric(name="CircuitBreakerRequeues", unit=MetricUnit.Count, value=1)
                
                return False  # Don't delete the message, it will be requeued
                
            except ExternalApiError as e:
                # Classify the error for proper handling
                error_context = ErrorClassifier.classify_exception(e)
                error_context.job_id = job_id
                error_context.component = "QueueProcessor"
                
                logger.error(f"External API call failed after retries", extra={
                    "job_id": job_id,
                    "error": str(e),
                    "error_type": error_context.error_type.value,
                    "retry_count": error_context.retry_count,
                    "circuit_breaker_state": self.api_client.get_circuit_breaker_state()
                })
                
                # Send notification for high severity errors
                self.notification_system.send_error_notification(error_context)
                
                # Update job status to failed with comprehensive error details
                error_details = {
                    "error_type": error_context.error_type.value,
                    "error_severity": error_context.severity.value,
                    "error_message": str(e),
                    "retry_count": error_context.retry_count,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "circuit_breaker_state": self.api_client.get_circuit_breaker_state()
                }
                
                if hasattr(e, 'details'):
                    error_details.update(e.details)
                
                self.dynamodb_ops.update_job_status(
                    job_id,
                    JobStatusEnum.FAILED,
                    error_details=error_details
                )
                
                # Publish comprehensive metrics
                metrics.add_metric(name="JobsFailed", unit=MetricUnit.Count, value=1)
                self.metrics_publisher.add_count_metric("JobsFailed", 1, {"JobStatus": "failed"})
                self.metrics_publisher.add_count_metric("JobFailuresByType", 1, {"ErrorType": error_context.error_type.value})
                
                return False
                
        except Exception as e:
            logger.error(f"Unexpected error processing message", extra={
                "message_id": message.get('MessageId'),
                "error": str(e)
            })
            metrics.add_metric(name="ProcessingErrors", unit=MetricUnit.Count, value=1)
            return False
    
    @capture_method
    def process_batch(self, messages: List[Dict[str, Any]]) -> Dict[str, int]:
        """
        Process a batch of SQS messages
        
        Args:
            messages: List of SQS messages
            
        Returns:
            Dict with processing statistics
        """
        stats = {
            "total": len(messages),
            "successful": 0,
            "failed": 0,
            "deleted": 0
        }
        
        for message in messages:
            try:
                success = self.process_message(message)
                
                if success:
                    stats["successful"] += 1
                    # Delete message from queue
                    if self.sqs_handler.delete_message(message['ReceiptHandle']):
                        stats["deleted"] += 1
                else:
                    stats["failed"] += 1
                    
            except Exception as e:
                logger.error(f"Error processing message", extra={
                    "message_id": message.get('MessageId'),
                    "error": str(e)
                })
                stats["failed"] += 1
        
        logger.info(f"Batch processing completed", extra=stats)
        
        # Add batch metrics
        metrics.add_metric(name="BatchSize", unit=MetricUnit.Count, value=stats["total"])
        metrics.add_metric(name="BatchSuccessful", unit=MetricUnit.Count, value=stats["successful"])
        metrics.add_metric(name="BatchFailed", unit=MetricUnit.Count, value=stats["failed"])
        
        return stats
    
    def _requeue_message_with_delay(self, message_body: Dict[str, Any], delay_seconds: int = 300) -> None:
        """
        Requeue message with delay for circuit breaker scenarios
        
        Args:
            message_body: Message to requeue
            delay_seconds: Delay before message becomes visible again
        """
        try:
            # Add requeue metadata
            requeue_count = message_body.get('requeue_count', 0) + 1
            message_body['requeue_count'] = requeue_count
            message_body['requeued_at'] = datetime.now(timezone.utc).isoformat()
            message_body['requeue_reason'] = 'circuit_breaker_open'
            
            # Send message back to queue with delay
            self.sqs_handler.send_message(
                message_body=message_body,
                delay_seconds=delay_seconds,
                message_attributes={
                    'MessageType': {
                        'StringValue': 'RequeuedJobRequest',
                        'DataType': 'String'
                    },
                    'RequeueCount': {
                        'StringValue': str(requeue_count),
                        'DataType': 'Number'
                    },
                    'RequeueReason': {
                        'StringValue': 'circuit_breaker_open',
                        'DataType': 'String'
                    }
                }
            )
            
            logger.info(f"Requeued message with delay", extra={
                "job_id": message_body.get('job_id'),
                "delay_seconds": delay_seconds,
                "requeue_count": requeue_count
            })
            
        except Exception as e:
            logger.error(f"Failed to requeue message: {str(e)}")
    
    @capture_method
    def monitor_and_adjust(self) -> Dict[str, Any]:
        """
        Monitor queue metrics, circuit breaker state, and adjust processing parameters
        
        Returns:
            Dict with monitoring data and recommendations
        """
        try:
            # Get scaling recommendations
            recommendation = self.queue_monitor.get_scaling_recommendation(MAX_QUEUE_SIZE)
            
            # Add circuit breaker state to monitoring
            circuit_breaker_state = self.api_client.get_circuit_breaker_state()
            if circuit_breaker_state:
                recommendation["circuit_breaker"] = circuit_breaker_state
                
                # Add circuit breaker metrics
                if circuit_breaker_state["state"] == "OPEN":
                    metrics.add_metric(name="CircuitBreakerOpen", unit=MetricUnit.Count, value=1)
                elif circuit_breaker_state["state"] == "HALF_OPEN":
                    metrics.add_metric(name="CircuitBreakerHalfOpen", unit=MetricUnit.Count, value=1)
                
                # Log circuit breaker state changes
                if circuit_breaker_state["state"] != "CLOSED":
                    logger.warning(f"Circuit breaker is {circuit_breaker_state['state']}", extra={
                        "circuit_breaker_state": circuit_breaker_state
                    })
            
            # Publish queue metrics
            self.sqs_handler.publish_queue_metrics()
            
            # Log recommendations
            logger.info(f"Queue monitoring completed", extra={
                "recommendation": recommendation
            })
            
            # Add monitoring metrics
            metrics.add_metric(
                name="CurrentQueueSize", 
                unit=MetricUnit.Count, 
                value=recommendation["current_queue_size"]
            )
            
            if recommendation["scale_up"]:
                metrics.add_metric(name="ScaleUpRecommendations", unit=MetricUnit.Count, value=1)
            elif recommendation["scale_down"]:
                metrics.add_metric(name="ScaleDownRecommendations", unit=MetricUnit.Count, value=1)
            
            # Add error rate monitoring
            self._monitor_error_rates(recommendation)
            
            return recommendation
            
        except Exception as e:
            logger.error(f"Error during monitoring", extra={"error": str(e)})
            return {}
    
    def _monitor_error_rates(self, recommendation: Dict[str, Any]) -> None:
        """
        Monitor error rates and trigger alerts if thresholds are exceeded
        
        Args:
            recommendation: Current monitoring recommendation
        """
        try:
            # This would typically query CloudWatch metrics for error rates
            # For now, we'll add placeholder logic that could be enhanced
            
            # Check if we should trigger error rate alerts
            current_queue_size = recommendation.get("current_queue_size", 0)
            
            # If queue is growing rapidly, it might indicate processing issues
            if current_queue_size > MAX_QUEUE_SIZE * 0.8:  # 80% of max queue size
                logger.warning(f"Queue size approaching maximum", extra={
                    "current_queue_size": current_queue_size,
                    "max_queue_size": MAX_QUEUE_SIZE,
                    "utilization_percent": (current_queue_size / MAX_QUEUE_SIZE) * 100
                })
                
                # Send high queue size notification
                error_context = ErrorContext(
                    error_type=ErrorType.SERVICE_UNAVAILABLE,
                    severity=ErrorSeverity.HIGH,
                    message=f"Queue size approaching maximum: {current_queue_size}/{MAX_QUEUE_SIZE}",
                    details={
                        "current_queue_size": current_queue_size,
                        "max_queue_size": MAX_QUEUE_SIZE,
                        "utilization_percent": (current_queue_size / MAX_QUEUE_SIZE) * 100
                    },
                    component="QueueProcessor",
                    timestamp=datetime.now(timezone.utc)
                )
                
                self.notification_system.send_error_notification(error_context)
                
        except Exception as e:
            logger.error(f"Error monitoring error rates: {str(e)}")


class ExternalApiError(Exception):
    """Custom exception for external API errors"""
    
    def __init__(self, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.details = details or {}


@capture_lambda_handler
@inject_lambda_context
@log_metrics
def lambda_handler(event: Dict[str, Any], context: LambdaContext) -> Dict[str, Any]:
    """
    Lambda handler for processing SQS messages
    
    Args:
        event: Lambda event containing SQS records
        context: Lambda context
        
    Returns:
        Dict with processing results
    """
    try:
        processor = QueueProcessor()
        
        # Monitor queue before processing
        monitoring_data = processor.monitor_and_adjust()
        
        # Extract SQS records from event
        records = event.get('Records', [])
        
        if not records:
            logger.info("No SQS records to process")
            return {
                "statusCode": 200,
                "body": json.dumps({
                    "message": "No records to process",
                    "monitoring": monitoring_data
                })
            }
        
        logger.info(f"Processing {len(records)} SQS records")
        
        # Process the batch
        stats = processor.process_batch(records)
        
        # Flush metrics before returning
        processor.metrics_publisher.flush_metrics()
        
        # Determine response based on processing results
        if stats["failed"] == 0:
            status_code = 200
            message = "All messages processed successfully"
        elif stats["successful"] > 0:
            status_code = 207  # Multi-status
            message = "Partial success"
        else:
            status_code = 500
            message = "All messages failed to process"
        
        response = {
            "statusCode": status_code,
            "body": json.dumps({
                "message": message,
                "stats": stats,
                "monitoring": monitoring_data
            })
        }
        
        logger.info(f"Lambda execution completed", extra={
            "status_code": status_code,
            "stats": stats
        })
        
        return response
        
    except Exception as e:
        logger.error(f"Lambda handler error", extra={"error": str(e)})
        metrics.add_metric(name="LambdaErrors", unit=MetricUnit.Count, value=1)
        
        return {
            "statusCode": 500,
            "body": json.dumps({
                "message": "Internal server error",
                "error": str(e)
            })
        }