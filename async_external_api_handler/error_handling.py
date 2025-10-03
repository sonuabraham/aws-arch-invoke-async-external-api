"""
Comprehensive error handling and recovery utilities for the async external API handler.
Implements retry logic with exponential backoff, dead letter queue processing,
and error notification systems.
"""
import json
import logging
import time
import random
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List, Callable, Union
from enum import Enum
from dataclasses import dataclass, asdict
import boto3
from botocore.exceptions import ClientError, BotoCoreError

try:
    from aws_lambda_powertools import Logger, Metrics
    from aws_lambda_powertools.metrics import MetricUnit
    POWERTOOLS_AVAILABLE = True
except ImportError:
    POWERTOOLS_AVAILABLE = False
    
    class MockLogger:
        def info(self, msg, extra=None): pass
        def error(self, msg, extra=None): pass
        def warning(self, msg, extra=None): pass
    
    class MockMetrics:
        def add_metric(self, **kwargs): pass
    
    class MockMetricUnit:
        Count = "Count"
        Milliseconds = "Milliseconds"
    
    Logger = MockLogger
    Metrics = MockMetrics
    MetricUnit = MockMetricUnit()

# Initialize logger and metrics
if POWERTOOLS_AVAILABLE:
    logger = Logger(service="ErrorHandling")
    metrics = Metrics(namespace="AsyncExternalApiHandler/ErrorHandling", service="ErrorHandling")
else:
    logger = Logger()
    metrics = Metrics()


class ErrorType(Enum):
    """Classification of error types for handling strategies"""
    TRANSIENT = "transient"
    PERMANENT = "permanent"
    RATE_LIMIT = "rate_limit"
    TIMEOUT = "timeout"
    VALIDATION = "validation"
    AUTHENTICATION = "authentication"
    AUTHORIZATION = "authorization"
    RESOURCE_NOT_FOUND = "resource_not_found"
    SERVICE_UNAVAILABLE = "service_unavailable"
    UNKNOWN = "unknown"


class ErrorSeverity(Enum):
    """Error severity levels for alerting"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class ErrorContext:
    """Context information for error handling"""
    error_type: ErrorType
    severity: ErrorSeverity
    message: str
    details: Dict[str, Any]
    timestamp: datetime
    job_id: Optional[str] = None
    component: Optional[str] = None
    retry_count: int = 0
    max_retries: int = 3
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization"""
        data = asdict(self)
        data['error_type'] = self.error_type.value
        data['severity'] = self.severity.value
        data['timestamp'] = self.timestamp.isoformat()
        return data


class RetryConfig:
    """Configuration for retry logic with exponential backoff"""
    
    def __init__(
        self,
        max_attempts: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        backoff_multiplier: float = 2.0,
        jitter: bool = True,
        retryable_errors: Optional[List[ErrorType]] = None
    ):
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.backoff_multiplier = backoff_multiplier
        self.jitter = jitter
        self.retryable_errors = retryable_errors or [
            ErrorType.TRANSIENT,
            ErrorType.RATE_LIMIT,
            ErrorType.TIMEOUT,
            ErrorType.SERVICE_UNAVAILABLE
        ]
    
    def calculate_delay(self, attempt: int) -> float:
        """Calculate delay for the given attempt with exponential backoff"""
        if attempt <= 0:
            return 0.0
        
        # Exponential backoff: base_delay * (backoff_multiplier ^ (attempt - 1))
        delay = self.base_delay * (self.backoff_multiplier ** (attempt - 1))
        
        # Cap at max_delay
        delay = min(delay, self.max_delay)
        
        # Add jitter to prevent thundering herd
        if self.jitter:
            jitter_range = delay * 0.1  # 10% jitter
            delay += random.uniform(-jitter_range, jitter_range)
        
        return max(0.0, delay)
    
    def should_retry(self, error_type: ErrorType, attempt: int) -> bool:
        """Determine if error should be retried"""
        return (
            attempt < self.max_attempts and
            error_type in self.retryable_errors
        )


class ErrorClassifier:
    """Classifies errors into types and determines handling strategy"""
    
    @staticmethod
    def classify_http_error(status_code: int, response_body: str = "") -> ErrorContext:
        """Classify HTTP errors"""
        timestamp = datetime.now(timezone.utc)
        
        if status_code == 400:
            return ErrorContext(
                error_type=ErrorType.VALIDATION,
                severity=ErrorSeverity.MEDIUM,
                message=f"Bad Request: {response_body}",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
        elif status_code == 401:
            return ErrorContext(
                error_type=ErrorType.AUTHENTICATION,
                severity=ErrorSeverity.HIGH,
                message="Authentication failed",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
        elif status_code == 403:
            return ErrorContext(
                error_type=ErrorType.AUTHORIZATION,
                severity=ErrorSeverity.HIGH,
                message="Authorization failed",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
        elif status_code == 404:
            return ErrorContext(
                error_type=ErrorType.RESOURCE_NOT_FOUND,
                severity=ErrorSeverity.MEDIUM,
                message="Resource not found",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
        elif status_code == 429:
            return ErrorContext(
                error_type=ErrorType.RATE_LIMIT,
                severity=ErrorSeverity.MEDIUM,
                message="Rate limit exceeded",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
        elif 500 <= status_code < 600:
            return ErrorContext(
                error_type=ErrorType.SERVICE_UNAVAILABLE,
                severity=ErrorSeverity.HIGH,
                message=f"Server error: {status_code}",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
        else:
            return ErrorContext(
                error_type=ErrorType.UNKNOWN,
                severity=ErrorSeverity.MEDIUM,
                message=f"Unknown HTTP error: {status_code}",
                details={"status_code": status_code, "response": response_body},
                timestamp=timestamp
            )
    
    @staticmethod
    def classify_exception(exception: Exception) -> ErrorContext:
        """Classify Python exceptions"""
        timestamp = datetime.now(timezone.utc)
        exception_name = type(exception).__name__
        
        # Network and timeout errors
        if "timeout" in exception_name.lower() or "timeout" in str(exception).lower():
            return ErrorContext(
                error_type=ErrorType.TIMEOUT,
                severity=ErrorSeverity.MEDIUM,
                message=f"Timeout error: {str(exception)}",
                details={"exception_type": exception_name, "exception_message": str(exception)},
                timestamp=timestamp
            )
        
        # Connection errors
        if "connection" in exception_name.lower() or "connection" in str(exception).lower():
            return ErrorContext(
                error_type=ErrorType.TRANSIENT,
                severity=ErrorSeverity.MEDIUM,
                message=f"Connection error: {str(exception)}",
                details={"exception_type": exception_name, "exception_message": str(exception)},
                timestamp=timestamp
            )
        
        # AWS service errors
        if isinstance(exception, (ClientError, BotoCoreError)):
            error_code = getattr(exception, 'response', {}).get('Error', {}).get('Code', 'Unknown')
            
            if error_code in ['Throttling', 'ThrottlingException', 'ProvisionedThroughputExceededException']:
                return ErrorContext(
                    error_type=ErrorType.RATE_LIMIT,
                    severity=ErrorSeverity.MEDIUM,
                    message=f"AWS throttling: {str(exception)}",
                    details={"exception_type": exception_name, "error_code": error_code},
                    timestamp=timestamp
                )
            elif error_code in ['ServiceUnavailable', 'InternalServerError']:
                return ErrorContext(
                    error_type=ErrorType.SERVICE_UNAVAILABLE,
                    severity=ErrorSeverity.HIGH,
                    message=f"AWS service unavailable: {str(exception)}",
                    details={"exception_type": exception_name, "error_code": error_code},
                    timestamp=timestamp
                )
        
        # Validation errors
        if "validation" in exception_name.lower() or isinstance(exception, ValueError):
            return ErrorContext(
                error_type=ErrorType.VALIDATION,
                severity=ErrorSeverity.MEDIUM,
                message=f"Validation error: {str(exception)}",
                details={"exception_type": exception_name, "exception_message": str(exception)},
                timestamp=timestamp
            )
        
        # Default to unknown
        return ErrorContext(
            error_type=ErrorType.UNKNOWN,
            severity=ErrorSeverity.MEDIUM,
            message=f"Unknown error: {str(exception)}",
            details={"exception_type": exception_name, "exception_message": str(exception)},
            timestamp=timestamp
        )


class RetryHandler:
    """Handles retry logic with exponential backoff"""
    
    def __init__(self, config: Optional[RetryConfig] = None):
        self.config = config or RetryConfig()
    
    def execute_with_retry(
        self,
        func: Callable,
        *args,
        error_context: Optional[ErrorContext] = None,
        **kwargs
    ) -> Any:
        """
        Execute function with retry logic
        
        Args:
            func: Function to execute
            *args: Function arguments
            error_context: Optional error context for tracking
            **kwargs: Function keyword arguments
            
        Returns:
            Function result
            
        Raises:
            Exception: Last exception if all retries exhausted
        """
        last_exception = None
        
        for attempt in range(1, self.config.max_attempts + 1):
            try:
                logger.info(f"Executing function attempt {attempt}/{self.config.max_attempts}")
                result = func(*args, **kwargs)
                
                if attempt > 1:
                    logger.info(f"Function succeeded on attempt {attempt}")
                    metrics.add_metric(name="RetrySuccess", unit=MetricUnit.Count, value=1)
                
                return result
                
            except Exception as e:
                last_exception = e
                
                # Classify the error
                if error_context:
                    error_ctx = error_context
                    error_ctx.retry_count = attempt
                else:
                    error_ctx = ErrorClassifier.classify_exception(e)
                    error_ctx.retry_count = attempt
                    error_ctx.max_retries = self.config.max_attempts
                
                logger.error(f"Function failed on attempt {attempt}: {str(e)}", extra={
                    "attempt": attempt,
                    "max_attempts": self.config.max_attempts,
                    "error_type": error_ctx.error_type.value,
                    "error_details": error_ctx.details
                })
                
                # Check if we should retry
                if not self.config.should_retry(error_ctx.error_type, attempt):
                    logger.error(f"Error type {error_ctx.error_type.value} not retryable or max attempts reached")
                    metrics.add_metric(name="RetryExhausted", unit=MetricUnit.Count, value=1)
                    raise e
                
                # Calculate delay and wait
                if attempt < self.config.max_attempts:
                    delay = self.config.calculate_delay(attempt)
                    logger.info(f"Retrying in {delay:.2f} seconds")
                    metrics.add_metric(name="RetryAttempt", unit=MetricUnit.Count, value=1)
                    time.sleep(delay)
        
        # All retries exhausted
        logger.error(f"All {self.config.max_attempts} retry attempts exhausted")
        metrics.add_metric(name="RetryFailure", unit=MetricUnit.Count, value=1)
        raise last_exception


class DeadLetterQueueProcessor:
    """Processes messages from dead letter queues"""
    
    def __init__(self, dlq_url: str, region_name: str = "us-east-1"):
        self.dlq_url = dlq_url
        self.sqs_client = boto3.client('sqs', region_name=region_name)
        self.region_name = region_name
    
    def process_dlq_messages(self, max_messages: int = 10) -> Dict[str, Any]:
        """
        Process messages from dead letter queue
        
        Args:
            max_messages: Maximum number of messages to process
            
        Returns:
            Processing statistics
        """
        stats = {
            "processed": 0,
            "requeued": 0,
            "archived": 0,
            "errors": 0
        }
        
        try:
            # Receive messages from DLQ
            response = self.sqs_client.receive_message(
                QueueUrl=self.dlq_url,
                MaxNumberOfMessages=min(max_messages, 10),
                WaitTimeSeconds=5,
                MessageAttributeNames=['All'],
                AttributeNames=['All']
            )
            
            messages = response.get('Messages', [])
            
            if not messages:
                logger.info("No messages in dead letter queue")
                return stats
            
            logger.info(f"Processing {len(messages)} messages from DLQ")
            
            for message in messages:
                try:
                    result = self._process_dlq_message(message)
                    
                    if result['action'] == 'requeue':
                        stats['requeued'] += 1
                    elif result['action'] == 'archive':
                        stats['archived'] += 1
                    
                    stats['processed'] += 1
                    
                    # Delete message from DLQ after processing
                    self.sqs_client.delete_message(
                        QueueUrl=self.dlq_url,
                        ReceiptHandle=message['ReceiptHandle']
                    )
                    
                except Exception as e:
                    logger.error(f"Error processing DLQ message: {str(e)}")
                    stats['errors'] += 1
            
            # Emit metrics
            metrics.add_metric(name="DLQMessagesProcessed", unit=MetricUnit.Count, value=stats['processed'])
            metrics.add_metric(name="DLQMessagesRequeued", unit=MetricUnit.Count, value=stats['requeued'])
            metrics.add_metric(name="DLQMessagesArchived", unit=MetricUnit.Count, value=stats['archived'])
            
            return stats
            
        except Exception as e:
            logger.error(f"Error processing DLQ: {str(e)}")
            stats['errors'] += 1
            return stats
    
    def _process_dlq_message(self, message: Dict[str, Any]) -> Dict[str, Any]:
        """
        Process individual DLQ message
        
        Args:
            message: SQS message from DLQ
            
        Returns:
            Processing result with action taken
        """
        try:
            # Parse message body
            message_body = json.loads(message['Body'])
            job_id = message_body.get('job_id')
            
            # Get message attributes
            receive_count = int(message.get('Attributes', {}).get('ApproximateReceiveCount', '0'))
            first_receive_timestamp = message.get('Attributes', {}).get('ApproximateFirstReceiveTimestamp')
            
            logger.info(f"Processing DLQ message for job {job_id}", extra={
                "job_id": job_id,
                "receive_count": receive_count,
                "first_receive_timestamp": first_receive_timestamp
            })
            
            # Determine action based on message analysis
            action = self._determine_dlq_action(message_body, receive_count)
            
            if action == 'requeue':
                # Attempt to requeue the message to main queue
                self._requeue_message(message_body)
                logger.info(f"Requeued message for job {job_id}")
            elif action == 'archive':
                # Archive the message for manual review
                self._archive_message(message_body, message)
                logger.info(f"Archived message for job {job_id}")
            
            return {"action": action, "job_id": job_id}
            
        except Exception as e:
            logger.error(f"Error processing DLQ message: {str(e)}")
            return {"action": "error", "error": str(e)}
    
    def _determine_dlq_action(self, message_body: Dict[str, Any], receive_count: int) -> str:
        """
        Determine what action to take for DLQ message
        
        Args:
            message_body: Parsed message body
            receive_count: Number of times message was received
            
        Returns:
            Action to take: 'requeue', 'archive', or 'discard'
        """
        # Check if this is a transient error that might be resolved
        request_data = message_body.get('request_data', {})
        external_api_url = request_data.get('external_api_url', '')
        
        # Simple heuristics for requeue decision
        # In production, this could be more sophisticated
        
        # Don't requeue if received too many times
        if receive_count > 5:
            return 'archive'
        
        # Don't requeue validation errors
        if 'validation' in str(message_body).lower():
            return 'archive'
        
        # Requeue potential transient errors
        if any(keyword in str(message_body).lower() for keyword in ['timeout', 'connection', 'unavailable']):
            return 'requeue'
        
        # Default to archive for manual review
        return 'archive'
    
    def _requeue_message(self, message_body: Dict[str, Any]) -> None:
        """
        Requeue message to main processing queue
        
        Args:
            message_body: Message to requeue
        """
        # This would need the main queue URL - for now just log
        logger.info("Would requeue message to main queue", extra={"message": message_body})
        # TODO: Implement actual requeuing to main queue
    
    def _archive_message(self, message_body: Dict[str, Any], original_message: Dict[str, Any]) -> None:
        """
        Archive message for manual review
        
        Args:
            message_body: Parsed message body
            original_message: Original SQS message
        """
        # Archive to S3 or DynamoDB for manual review
        archive_data = {
            "message_body": message_body,
            "original_message": original_message,
            "archived_at": datetime.now(timezone.utc).isoformat(),
            "reason": "DLQ processing"
        }
        
        logger.info("Archiving message for manual review", extra={"archive_data": archive_data})
        # TODO: Implement actual archiving to S3 or DynamoDB


class ErrorNotificationSystem:
    """Handles error notifications and alerting"""
    
    def __init__(self, sns_topic_arn: Optional[str] = None, region_name: str = "us-east-1"):
        self.sns_topic_arn = sns_topic_arn
        self.sns_client = boto3.client('sns', region_name=region_name) if sns_topic_arn else None
        self.region_name = region_name
    
    def send_error_notification(self, error_context: ErrorContext) -> bool:
        """
        Send error notification based on severity
        
        Args:
            error_context: Error context with details
            
        Returns:
            True if notification sent successfully
        """
        try:
            # Only send notifications for high and critical severity errors
            if error_context.severity not in [ErrorSeverity.HIGH, ErrorSeverity.CRITICAL]:
                return True
            
            # Create notification message
            notification = self._create_notification_message(error_context)
            
            # Send to SNS if configured
            if self.sns_client and self.sns_topic_arn:
                self._send_sns_notification(notification, error_context)
            
            # Log the error for CloudWatch
            self._log_error_for_monitoring(error_context)
            
            # Emit CloudWatch metrics
            self._emit_error_metrics(error_context)
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to send error notification: {str(e)}")
            return False
    
    def _create_notification_message(self, error_context: ErrorContext) -> Dict[str, Any]:
        """Create structured notification message"""
        return {
            "alert_type": "AsyncExternalApiHandler Error",
            "severity": error_context.severity.value,
            "error_type": error_context.error_type.value,
            "message": error_context.message,
            "job_id": error_context.job_id,
            "component": error_context.component,
            "timestamp": error_context.timestamp.isoformat(),
            "details": error_context.details,
            "retry_count": error_context.retry_count,
            "max_retries": error_context.max_retries
        }
    
    def _send_sns_notification(self, notification: Dict[str, Any], error_context: ErrorContext) -> None:
        """Send notification via SNS"""
        try:
            subject = f"[{error_context.severity.value.upper()}] AsyncExternalApiHandler Error"
            
            self.sns_client.publish(
                TopicArn=self.sns_topic_arn,
                Subject=subject,
                Message=json.dumps(notification, indent=2)
            )
            
            logger.info("SNS notification sent", extra={"topic_arn": self.sns_topic_arn})
            
        except Exception as e:
            logger.error(f"Failed to send SNS notification: {str(e)}")
    
    def _log_error_for_monitoring(self, error_context: ErrorContext) -> None:
        """Log error in structured format for CloudWatch monitoring"""
        log_data = {
            "error_type": error_context.error_type.value,
            "severity": error_context.severity.value,
            "job_id": error_context.job_id,
            "component": error_context.component,
            "retry_count": error_context.retry_count,
            "details": error_context.details
        }
        
        if error_context.severity == ErrorSeverity.CRITICAL:
            logger.error(f"CRITICAL ERROR: {error_context.message}", extra=log_data)
        elif error_context.severity == ErrorSeverity.HIGH:
            logger.error(f"HIGH SEVERITY ERROR: {error_context.message}", extra=log_data)
        else:
            logger.warning(f"ERROR: {error_context.message}", extra=log_data)
    
    def _emit_error_metrics(self, error_context: ErrorContext) -> None:
        """Emit CloudWatch metrics for error tracking"""
        # Error count by type
        metrics.add_metric(
            name="ErrorsByType",
            unit=MetricUnit.Count,
            value=1
        )
        
        # Error count by severity
        metrics.add_metric(
            name="ErrorsBySeverity",
            unit=MetricUnit.Count,
            value=1
        )
        
        # Component-specific errors
        if error_context.component:
            metrics.add_metric(
                name="ErrorsByComponent",
                unit=MetricUnit.Count,
                value=1
            )


class ErrorRecoverySystem:
    """
    Comprehensive error recovery system with multiple recovery strategies
    """
    
    def __init__(self, 
                 dynamodb_table_name: str,
                 sqs_queue_url: str,
                 notification_system: Optional[ErrorNotificationSystem] = None,
                 region_name: str = "us-east-1"):
        """
        Initialize error recovery system
        
        Args:
            dynamodb_table_name: DynamoDB table for job tracking
            sqs_queue_url: SQS queue URL for requeuing
            notification_system: Error notification system
            region_name: AWS region
        """
        self.dynamodb_table_name = dynamodb_table_name
        self.sqs_queue_url = sqs_queue_url
        self.notification_system = notification_system
        self.region_name = region_name
        
        # Initialize AWS clients
        self.dynamodb = boto3.resource('dynamodb', region_name=region_name)
        self.sqs = boto3.client('sqs', region_name=region_name)
        
        # Recovery strategies
        self.recovery_strategies = {
            ErrorType.TRANSIENT: self._handle_transient_error,
            ErrorType.RATE_LIMIT: self._handle_rate_limit_error,
            ErrorType.TIMEOUT: self._handle_timeout_error,
            ErrorType.SERVICE_UNAVAILABLE: self._handle_service_unavailable_error,
            ErrorType.AUTHENTICATION: self._handle_authentication_error,
            ErrorType.VALIDATION: self._handle_validation_error,
            ErrorType.PERMANENT: self._handle_permanent_error
        }
    
    def recover_from_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Attempt to recover from error using appropriate strategy
        
        Args:
            error_context: Error context with details
            job_data: Job data for recovery
            
        Returns:
            Recovery result with action taken
        """
        try:
            logger.info(f"Attempting error recovery", extra={
                "job_id": error_context.job_id,
                "error_type": error_context.error_type.value,
                "error_severity": error_context.severity.value
            })
            
            # Get recovery strategy for error type
            recovery_strategy = self.recovery_strategies.get(
                error_context.error_type, 
                self._handle_unknown_error
            )
            
            # Execute recovery strategy
            recovery_result = recovery_strategy(error_context, job_data)
            
            # Log recovery action
            logger.info(f"Error recovery completed", extra={
                "job_id": error_context.job_id,
                "recovery_action": recovery_result.get("action"),
                "recovery_success": recovery_result.get("success", False)
            })
            
            return recovery_result
            
        except Exception as e:
            logger.error(f"Error recovery failed: {str(e)}", extra={
                "job_id": error_context.job_id,
                "error_type": error_context.error_type.value
            })
            
            return {
                "success": False,
                "action": "recovery_failed",
                "error": str(e)
            }
    
    def _handle_transient_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle transient errors with exponential backoff requeue"""
        requeue_count = job_data.get('requeue_count', 0)
        max_requeues = 5
        
        if requeue_count < max_requeues:
            # Calculate exponential backoff delay
            delay_seconds = min(300, 60 * (2 ** requeue_count))  # Max 5 minutes
            
            self._requeue_job(error_context.job_id, job_data, delay_seconds, "transient_error")
            
            return {
                "success": True,
                "action": "requeued",
                "delay_seconds": delay_seconds,
                "requeue_count": requeue_count + 1
            }
        else:
            return self._handle_permanent_error(error_context, job_data)
    
    def _handle_rate_limit_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle rate limit errors with adaptive delay"""
        # Use longer delay for rate limit errors
        delay_seconds = 600  # 10 minutes
        
        self._requeue_job(error_context.job_id, job_data, delay_seconds, "rate_limit")
        
        return {
            "success": True,
            "action": "requeued_rate_limit",
            "delay_seconds": delay_seconds
        }
    
    def _handle_timeout_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle timeout errors with retry"""
        return self._handle_transient_error(error_context, job_data)
    
    def _handle_service_unavailable_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle service unavailable errors"""
        # Longer delay for service unavailable
        delay_seconds = 900  # 15 minutes
        
        self._requeue_job(error_context.job_id, job_data, delay_seconds, "service_unavailable")
        
        return {
            "success": True,
            "action": "requeued_service_unavailable",
            "delay_seconds": delay_seconds
        }
    
    def _handle_authentication_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle authentication errors - typically permanent"""
        self._mark_job_failed(error_context.job_id, error_context, "authentication_failed")
        
        # Send high priority notification
        if self.notification_system:
            error_context.severity = ErrorSeverity.HIGH
            self.notification_system.send_error_notification(error_context)
        
        return {
            "success": False,
            "action": "marked_failed",
            "reason": "authentication_error"
        }
    
    def _handle_validation_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle validation errors - typically permanent"""
        self._mark_job_failed(error_context.job_id, error_context, "validation_failed")
        
        return {
            "success": False,
            "action": "marked_failed",
            "reason": "validation_error"
        }
    
    def _handle_permanent_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle permanent errors"""
        self._mark_job_failed(error_context.job_id, error_context, "permanent_failure")
        
        # Send notification for permanent failures
        if self.notification_system:
            self.notification_system.send_error_notification(error_context)
        
        return {
            "success": False,
            "action": "marked_failed",
            "reason": "permanent_error"
        }
    
    def _handle_unknown_error(self, error_context: ErrorContext, job_data: Dict[str, Any]) -> Dict[str, Any]:
        """Handle unknown errors with conservative approach"""
        # Treat unknown errors as transient initially
        return self._handle_transient_error(error_context, job_data)
    
    def _requeue_job(self, job_id: str, job_data: Dict[str, Any], delay_seconds: int, reason: str) -> None:
        """
        Requeue job with delay
        
        Args:
            job_id: Job ID
            job_data: Job data
            delay_seconds: Delay before processing
            reason: Reason for requeue
        """
        try:
            # Update requeue metadata
            requeue_count = job_data.get('requeue_count', 0) + 1
            job_data['requeue_count'] = requeue_count
            job_data['requeued_at'] = datetime.now(timezone.utc).isoformat()
            job_data['requeue_reason'] = reason
            
            # Send to SQS with delay
            self.sqs.send_message(
                QueueUrl=self.sqs_queue_url,
                MessageBody=json.dumps(job_data),
                DelaySeconds=min(delay_seconds, 900),  # SQS max delay is 15 minutes
                MessageAttributes={
                    'MessageType': {
                        'StringValue': 'RecoveredJobRequest',
                        'DataType': 'String'
                    },
                    'RequeueCount': {
                        'StringValue': str(requeue_count),
                        'DataType': 'Number'
                    },
                    'RequeueReason': {
                        'StringValue': reason,
                        'DataType': 'String'
                    }
                }
            )
            
            logger.info(f"Job requeued for recovery", extra={
                "job_id": job_id,
                "delay_seconds": delay_seconds,
                "requeue_count": requeue_count,
                "reason": reason
            })
            
        except Exception as e:
            logger.error(f"Failed to requeue job {job_id}: {str(e)}")
            raise e
    
    def _mark_job_failed(self, job_id: str, error_context: ErrorContext, failure_reason: str) -> None:
        """
        Mark job as permanently failed
        
        Args:
            job_id: Job ID
            error_context: Error context
            failure_reason: Reason for failure
        """
        try:
            table = self.dynamodb.Table(self.dynamodb_table_name)
            
            error_details = {
                "error_type": error_context.error_type.value,
                "error_severity": error_context.severity.value,
                "error_message": error_context.message,
                "failure_reason": failure_reason,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "details": error_context.details
            }
            
            table.update_item(
                Key={'jobId': job_id},
                UpdateExpression='SET #status = :status, #error_details = :error_details, #updated_at = :updated_at',
                ExpressionAttributeNames={
                    '#status': 'status',
                    '#error_details': 'error_details',
                    '#updated_at': 'updated_at'
                },
                ExpressionAttributeValues={
                    ':status': 'FAILED',
                    ':error_details': error_details,
                    ':updated_at': datetime.now(timezone.utc).isoformat()
                }
            )
            
            logger.info(f"Job marked as failed", extra={
                "job_id": job_id,
                "failure_reason": failure_reason
            })
            
        except Exception as e:
            logger.error(f"Failed to mark job {job_id} as failed: {str(e)}")
            raise e


# Convenience function for easy error handling
def handle_error_with_retry(
    func: Callable,
    *args,
    retry_config: Optional[RetryConfig] = None,
    notification_system: Optional[ErrorNotificationSystem] = None,
    job_id: Optional[str] = None,
    component: Optional[str] = None,
    **kwargs
) -> Any:
    """
    Convenience function to handle errors with retry and notification
    
    Args:
        func: Function to execute
        *args: Function arguments
        retry_config: Retry configuration
        notification_system: Error notification system
        job_id: Job ID for context
        component: Component name for context
        **kwargs: Function keyword arguments
        
    Returns:
        Function result
    """
    retry_handler = RetryHandler(retry_config)
    
    try:
        return retry_handler.execute_with_retry(func, *args, **kwargs)
        
    except Exception as e:
        # Classify and handle the error
        error_context = ErrorClassifier.classify_exception(e)
        error_context.job_id = job_id
        error_context.component = component
        
        # Send notification if system is configured
        if notification_system:
            notification_system.send_error_notification(error_context)
        
        # Re-raise the exception
        raise e