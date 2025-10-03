"""
Dead Letter Queue Processor Lambda Function
Handles messages that failed processing in the main queue
"""
import json
import os
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError

try:
    from aws_lambda_powertools import Logger, Metrics, Tracer
    from aws_lambda_powertools.metrics import MetricUnit
    from aws_lambda_powertools.utilities.typing import LambdaContext
    POWERTOOLS_AVAILABLE = True
except ImportError:
    # Fallback for testing environment
    import logging
    
    class MockLogger:
        def info(self, msg, extra=None): pass
        def error(self, msg, extra=None): pass
        def warning(self, msg, extra=None): pass
        def inject_lambda_context(self, **kwargs): 
            def decorator(func): return func
            return decorator
    
    class MockMetrics:
        def add_metric(self, **kwargs): pass
        def log_metrics(self, **kwargs):
            def decorator(func): return func
            return decorator
    
    class MockTracer:
        def capture_method(self, func): return func
        def capture_lambda_handler(self, func): return func
    
    class MockMetricUnit:
        Count = "Count"
        Milliseconds = "Milliseconds"
    
    class LambdaContext:
        def __init__(self):
            self.function_name = "test"
            self.aws_request_id = "test-request-id"
    
    Logger = MockLogger
    Metrics = MockMetrics
    Tracer = MockTracer
    MetricUnit = MockMetricUnit()
    POWERTOOLS_AVAILABLE = False

from .error_handling import (
    DeadLetterQueueProcessor, 
    ErrorNotificationSystem, 
    ErrorClassifier, 
    ErrorContext, 
    ErrorType, 
    ErrorSeverity
)
from .dynamodb_operations import DynamoDBJobOperations
from .models.job_status import JobStatusEnum

# Initialize AWS Lambda Powertools
if POWERTOOLS_AVAILABLE:
    logger = Logger(service="DLQProcessor")
    metrics = Metrics(namespace="AsyncExternalApiHandler/DLQProcessor", service="DLQProcessor")
    tracer = Tracer(service="DLQProcessor")
else:
    logger = Logger()
    metrics = Metrics()
    tracer = Tracer()

# Environment variables
DLQ_URL = os.environ.get('DLQ_URL')
MAIN_QUEUE_URL = os.environ.get('MAIN_QUEUE_URL')
DYNAMODB_TABLE_NAME = os.environ.get('DYNAMODB_TABLE_NAME', 'AsyncJobTokens')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')
ARCHIVE_BUCKET = os.environ.get('ARCHIVE_BUCKET')
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')
MAX_REQUEUE_ATTEMPTS = int(os.environ.get('MAX_REQUEUE_ATTEMPTS', '3'))


class EnhancedDLQProcessor(DeadLetterQueueProcessor):
    """Enhanced DLQ processor with additional functionality"""
    
    def __init__(self, dlq_url: str, main_queue_url: str, region_name: str = "us-east-1"):
        super().__init__(dlq_url, region_name)
        self.main_queue_url = main_queue_url
        self.dynamodb_ops = DynamoDBJobOperations(DYNAMODB_TABLE_NAME, region_name)
        self.s3_client = boto3.client('s3', region_name=region_name) if ARCHIVE_BUCKET else None
        self.notification_system = ErrorNotificationSystem(SNS_TOPIC_ARN, region_name)
    
    def _requeue_message(self, message_body: Dict[str, Any]) -> None:
        """
        Requeue message to main processing queue
        
        Args:
            message_body: Message to requeue
        """
        try:
            job_id = message_body.get('job_id')
            
            # Check requeue attempts
            requeue_count = message_body.get('requeue_count', 0)
            if requeue_count >= MAX_REQUEUE_ATTEMPTS:
                logger.warning(f"Max requeue attempts reached for job {job_id}")
                self._archive_message(message_body, {"reason": "max_requeue_attempts"})
                return
            
            # Increment requeue count
            message_body['requeue_count'] = requeue_count + 1
            message_body['requeued_at'] = datetime.now(timezone.utc).isoformat()
            
            # Send to main queue
            self.sqs_client.send_message(
                QueueUrl=self.main_queue_url,
                MessageBody=json.dumps(message_body),
                MessageAttributes={
                    'MessageType': {
                        'StringValue': 'RequeuedJobRequest',
                        'DataType': 'String'
                    },
                    'RequeueCount': {
                        'StringValue': str(message_body['requeue_count']),
                        'DataType': 'Number'
                    }
                }
            )
            
            logger.info(f"Requeued job {job_id} to main queue", extra={
                "job_id": job_id,
                "requeue_count": message_body['requeue_count']
            })
            
            # Update job status
            self.dynamodb_ops.update_job_status(
                job_id=job_id,
                status=JobStatusEnum.QUEUED,
                metadata={
                    "requeued_at": message_body['requeued_at'],
                    "requeue_count": message_body['requeue_count']
                }
            )
            
        except Exception as e:
            logger.error(f"Failed to requeue message: {str(e)}")
            # Fall back to archiving
            self._archive_message(message_body, {"reason": "requeue_failed", "error": str(e)})
    
    def _archive_message(self, message_body: Dict[str, Any], original_message: Dict[str, Any]) -> None:
        """
        Archive message for manual review
        
        Args:
            message_body: Parsed message body
            original_message: Original SQS message
        """
        try:
            job_id = message_body.get('job_id', 'unknown')
            archive_key = f"dlq-messages/{datetime.now(timezone.utc).strftime('%Y/%m/%d')}/{job_id}-{datetime.now(timezone.utc).strftime('%H%M%S')}.json"
            
            archive_data = {
                "job_id": job_id,
                "message_body": message_body,
                "original_message": original_message,
                "archived_at": datetime.now(timezone.utc).isoformat(),
                "archive_reason": original_message.get("reason", "DLQ processing")
            }
            
            # Archive to S3 if bucket is configured
            if self.s3_client and ARCHIVE_BUCKET:
                self.s3_client.put_object(
                    Bucket=ARCHIVE_BUCKET,
                    Key=archive_key,
                    Body=json.dumps(archive_data, indent=2),
                    ContentType='application/json'
                )
                
                logger.info(f"Archived message to S3", extra={
                    "job_id": job_id,
                    "bucket": ARCHIVE_BUCKET,
                    "key": archive_key
                })
            
            # Update job status to failed with archive information
            if job_id != 'unknown':
                error_details = {
                    "error_type": "DLQ_ARCHIVED",
                    "error_message": "Message archived from dead letter queue",
                    "archive_location": f"s3://{ARCHIVE_BUCKET}/{archive_key}" if ARCHIVE_BUCKET else "local_log",
                    "archived_at": archive_data["archived_at"]
                }
                
                self.dynamodb_ops.update_job_status(
                    job_id=job_id,
                    status=JobStatusEnum.FAILED,
                    error_details=error_details
                )
            
            # Send notification for archived messages
            error_context = ErrorContext(
                error_type=ErrorType.PERMANENT,
                severity=ErrorSeverity.HIGH,
                message=f"Job {job_id} archived from DLQ",
                details=archive_data,
                job_id=job_id,
                component="DLQProcessor",
                timestamp=datetime.now(timezone.utc)
            )
            
            self.notification_system.send_error_notification(error_context)
            
        except Exception as e:
            logger.error(f"Failed to archive message: {str(e)}")
    
    def _determine_dlq_action(self, message_body: Dict[str, Any], receive_count: int) -> str:
        """
        Enhanced logic to determine what action to take for DLQ message
        
        Args:
            message_body: Parsed message body
            receive_count: Number of times message was received
            
        Returns:
            Action to take: 'requeue', 'archive', or 'discard'
        """
        job_id = message_body.get('job_id')
        request_data = message_body.get('request_data', {})
        
        # Check requeue count
        requeue_count = message_body.get('requeue_count', 0)
        if requeue_count >= MAX_REQUEUE_ATTEMPTS:
            logger.info(f"Max requeue attempts reached for job {job_id}")
            return 'archive'
        
        # Don't requeue if received too many times in DLQ
        if receive_count > 5:
            logger.info(f"High DLQ receive count ({receive_count}) for job {job_id}")
            return 'archive'
        
        # Check job age - don't requeue very old jobs
        try:
            job_data = self.dynamodb_ops.get_job_token(job_id)
            if job_data:
                created_at = datetime.fromisoformat(job_data.get('created_at', ''))
                age_hours = (datetime.now(timezone.utc) - created_at).total_seconds() / 3600
                
                if age_hours > 24:  # Don't requeue jobs older than 24 hours
                    logger.info(f"Job {job_id} too old ({age_hours:.1f} hours)")
                    return 'archive'
        except Exception as e:
            logger.warning(f"Could not check job age for {job_id}: {str(e)}")
        
        # Analyze error patterns
        error_indicators = {
            'validation': ['validation', 'invalid', 'bad request', '400'],
            'authentication': ['unauthorized', 'forbidden', '401', '403'],
            'not_found': ['not found', '404'],
            'permanent': ['permanent', 'invalid url', 'malformed']
        }
        
        message_str = json.dumps(message_body).lower()
        
        for error_type, keywords in error_indicators.items():
            if any(keyword in message_str for keyword in keywords):
                logger.info(f"Detected {error_type} error for job {job_id}")
                return 'archive'
        
        # Check for transient error indicators
        transient_indicators = [
            'timeout', 'connection', 'unavailable', 'throttl', 'rate limit',
            '429', '500', '502', '503', '504', 'network', 'dns'
        ]
        
        if any(indicator in message_str for indicator in transient_indicators):
            logger.info(f"Detected transient error for job {job_id}")
            return 'requeue'
        
        # Default to archive for unknown errors
        logger.info(f"Unknown error pattern for job {job_id}, archiving")
        return 'archive'


@tracer.capture_lambda_handler
@logger.inject_lambda_context
@metrics.log_metrics(capture_cold_start_metric=True)
def lambda_handler(event: Dict[str, Any], context: LambdaContext) -> Dict[str, Any]:
    """
    Lambda handler for processing dead letter queue messages
    
    Args:
        event: Lambda event containing SQS records from DLQ
        context: Lambda context
        
    Returns:
        Dict with processing results
    """
    try:
        logger.info("Starting DLQ processing", extra={
            "records_count": len(event.get('Records', []))
        })
        
        # Validate environment
        if not DLQ_URL:
            raise ValueError("DLQ_URL environment variable is required")
        
        if not MAIN_QUEUE_URL:
            raise ValueError("MAIN_QUEUE_URL environment variable is required")
        
        # Initialize processor
        processor = EnhancedDLQProcessor(DLQ_URL, MAIN_QUEUE_URL, AWS_REGION)
        
        # Process DLQ messages
        max_messages = min(len(event.get('Records', [])), 10)
        stats = processor.process_dlq_messages(max_messages)
        
        # Add metrics
        metrics.add_metric(name="DLQMessagesProcessed", unit=MetricUnit.Count, value=stats['processed'])
        metrics.add_metric(name="DLQMessagesRequeued", unit=MetricUnit.Count, value=stats['requeued'])
        metrics.add_metric(name="DLQMessagesArchived", unit=MetricUnit.Count, value=stats['archived'])
        metrics.add_metric(name="DLQProcessingErrors", unit=MetricUnit.Count, value=stats['errors'])
        
        # Determine response status
        if stats['errors'] == 0:
            status_code = 200
            message = "DLQ processing completed successfully"
        elif stats['processed'] > stats['errors']:
            status_code = 207  # Multi-status
            message = "DLQ processing completed with some errors"
        else:
            status_code = 500
            message = "DLQ processing failed"
        
        response = {
            "statusCode": status_code,
            "body": json.dumps({
                "message": message,
                "stats": stats
            })
        }
        
        logger.info("DLQ processing completed", extra={
            "status_code": status_code,
            "stats": stats
        })
        
        return response
        
    except Exception as e:
        logger.error(f"DLQ Lambda handler error: {str(e)}")
        metrics.add_metric(name="DLQLambdaErrors", unit=MetricUnit.Count, value=1)
        
        # Send error notification
        try:
            notification_system = ErrorNotificationSystem(SNS_TOPIC_ARN, AWS_REGION)
            error_context = ErrorContext(
                error_type=ErrorType.UNKNOWN,
                severity=ErrorSeverity.CRITICAL,
                message=f"DLQ processor Lambda failed: {str(e)}",
                details={"error": str(e), "event": event},
                component="DLQProcessor",
                timestamp=datetime.now(timezone.utc)
            )
            notification_system.send_error_notification(error_context)
        except Exception as notification_error:
            logger.error(f"Failed to send error notification: {str(notification_error)}")
        
        return {
            "statusCode": 500,
            "body": json.dumps({
                "message": "DLQ processing failed",
                "error": str(e)
            })
        }


def validate_environment():
    """
    Validate required environment variables
    
    Raises:
        RuntimeError: If required environment variables are missing
    """
    required_vars = {
        'DLQ_URL': DLQ_URL,
        'MAIN_QUEUE_URL': MAIN_QUEUE_URL,
        'DYNAMODB_TABLE_NAME': DYNAMODB_TABLE_NAME,
        'AWS_REGION': AWS_REGION
    }
    
    missing_vars = [var for var, value in required_vars.items() if not value]
    
    if missing_vars:
        error_msg = f"Missing required environment variables: {', '.join(missing_vars)}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)
    
    logger.info("DLQ processor environment validation passed")


# Validate environment on module load
try:
    validate_environment()
except RuntimeError as e:
    logger.error(f"Environment validation failed: {e}")