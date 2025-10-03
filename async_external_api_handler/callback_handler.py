"""
Lambda function for handling external service callbacks
"""
import json
import logging
import os
from typing import Dict, Any

import boto3

# Conditional imports for AWS Lambda Powertools (for testing compatibility)
try:
    from aws_lambda_powertools import Logger, Tracer, Metrics
    from aws_lambda_powertools.logging import correlation_paths
    from aws_lambda_powertools.metrics import MetricUnit
    from aws_lambda_powertools.event_handler import APIGatewayRestResolver
    from aws_lambda_powertools.event_handler.exceptions import BadRequestError, InternalServerError
    POWERTOOLS_AVAILABLE = True
except ImportError:
    # Fallback for testing environment
    POWERTOOLS_AVAILABLE = False
    
    class MockLogger:
        def info(self, msg, extra=None): pass
        def error(self, msg, extra=None): pass
        def warning(self, msg, extra=None): pass
        def inject_lambda_context(self, **kwargs): 
            def decorator(func): return func
            return decorator
    
    class MockTracer:
        def capture_method(self, func): return func
        def capture_lambda_handler(self, func): return func
    
    class MockMetrics:
        def add_metric(self, **kwargs): pass
        def add_metadata(self, **kwargs): pass
        def log_metrics(self, **kwargs):
            def decorator(func): return func
            return decorator
    
    class MockAPIGatewayRestResolver:
        def __init__(self): 
            self.current_event = None
        def post(self, path): 
            def decorator(func): return func
            return decorator
        def resolve(self, event, context):
            self.current_event = MockEvent(event)
            # Simple routing for testing
            if event.get("httpMethod") == "POST" and event.get("path") == "/callbacks":
                return handle_callback()
            return {"statusCode": 404, "body": json.dumps({"error": "Not found"})}
    
    class MockEvent:
        def __init__(self, event):
            self._event = event
        @property
        def json_body(self):
            body = self._event.get("body", "")
            return json.loads(body) if body else None
    
    Logger = MockLogger
    Tracer = MockTracer
    Metrics = MockMetrics
    APIGatewayRestResolver = MockAPIGatewayRestResolver
    
    class BadRequestError(Exception):
        pass
    
    class InternalServerError(Exception):
        pass
    
    class MetricUnit:
        Count = "Count"
    
    correlation_paths = type('obj', (object,), {'API_GATEWAY_REST': None})

from .models.external_callback import ExternalCallback
from .models.job_status import JobStatusEnum
from .dynamodb_operations import DynamoDBJobOperations, DynamoDBOperationError
from .error_handling import (
    ErrorClassifier, 
    ErrorNotificationSystem, 
    ErrorContext, 
    ErrorType, 
    ErrorSeverity
)

# Initialize AWS Lambda Powertools
if POWERTOOLS_AVAILABLE:
    logger = Logger(service="CallbackHandler")
    # Use disabled tracer to avoid X-Ray dependency
    tracer = Tracer(disabled=True)
    metrics = Metrics(namespace="AsyncExternalApiHandler", service="CallbackHandler")
    app = APIGatewayRestResolver()
else:
    logger = Logger()
    tracer = Tracer()
    metrics = Metrics()
    app = APIGatewayRestResolver()

# Environment variables
DYNAMODB_TABLE_NAME = os.environ.get('DYNAMODB_TABLE_NAME', 'AsyncJobTokens')
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN')

# Initialize AWS clients (will be initialized when needed)
_stepfunctions_client = None
_dynamodb_operations = None
_notification_system = None

def get_stepfunctions_client():
    """Get Step Functions client with lazy initialization"""
    global _stepfunctions_client
    if _stepfunctions_client is None:
        _stepfunctions_client = boto3.client('stepfunctions', region_name=AWS_REGION)
    return _stepfunctions_client

def get_dynamodb_operations():
    """Get DynamoDB operations with lazy initialization"""
    global _dynamodb_operations
    if _dynamodb_operations is None:
        _dynamodb_operations = DynamoDBJobOperations(DYNAMODB_TABLE_NAME, AWS_REGION)
    return _dynamodb_operations

def get_notification_system():
    """Get error notification system with lazy initialization"""
    global _notification_system
    if _notification_system is None:
        _notification_system = ErrorNotificationSystem(SNS_TOPIC_ARN, AWS_REGION)
    return _notification_system


class CallbackHandlerError(Exception):
    """Custom exception for callback handler errors"""
    pass


@app.post("/callbacks")
@tracer.capture_method
def handle_callback():
    """
    Handle external service callback
    
    Returns:
        Dict containing callback processing result
    """
    try:
        # Parse request body
        request_body = app.current_event.json_body
        if not request_body:
            raise BadRequestError("Request body is required")

        logger.info("Processing callback", extra={
            "callback_data": {k: v for k, v in request_body.items() if k != 'result'}
        })

        # Validate callback payload
        try:
            callback = ExternalCallback(**request_body)
        except Exception as e:
            logger.error("Callback validation failed", extra={"error": str(e)})
            raise BadRequestError(f"Invalid callback payload: {str(e)}")

        # Process the callback
        try:
            result = process_callback(callback)
            
            # Record metrics
            metrics.add_metric(name="CallbacksProcessed", unit=MetricUnit.Count, value=1)
            metrics.add_metadata(key="job_id", value=callback.job_id)
            metrics.add_metadata(key="callback_status", value=callback.status)

            logger.info("Callback processed successfully", extra={
                "job_id": callback.job_id,
                "status": callback.status,
                "result": result
            })

            return result
            
        except CallbackHandlerError as e:
            logger.error("Callback processing failed", extra={
                "job_id": callback.job_id,
                "error": str(e)
            })
            raise InternalServerError(str(e))

    except BadRequestError:
        metrics.add_metric(name="BadCallbacks", unit=MetricUnit.Count, value=1)
        raise
    except InternalServerError:
        metrics.add_metric(name="CallbackErrors", unit=MetricUnit.Count, value=1)
        raise
    except Exception as e:
        logger.error("Unexpected error in handle_callback", extra={"error": str(e)})
        metrics.add_metric(name="UnexpectedCallbackErrors", unit=MetricUnit.Count, value=1)
        raise InternalServerError("An unexpected error occurred")


def process_callback(callback: ExternalCallback) -> Dict[str, Any]:
    """
    Process external service callback and complete Step Functions task
    
    Args:
        callback: Validated callback data
        
    Returns:
        Dict containing processing result
        
    Raises:
        CallbackHandlerError: If callback processing fails
    """
    try:
        # Retrieve job token from DynamoDB
        job_data = get_dynamodb_operations().get_job_token(callback.job_id)
        
        if job_data is None:
            logger.error("Job not found", extra={"job_id": callback.job_id})
            raise CallbackHandlerError(f"Job {callback.job_id} not found")
        
        task_token = job_data.get('task_token')
        if not task_token:
            logger.error("Task token not found", extra={"job_id": callback.job_id})
            raise CallbackHandlerError(f"Task token not found for job {callback.job_id}")
        
        logger.info("Retrieved job data", extra={
            "job_id": callback.job_id,
            "current_status": job_data.get('status')
        })
        
        # Determine success or failure based on callback status
        success_statuses = {'success', 'completed', 'done', 'finished'}
        failure_statuses = {'error', 'failed', 'failure', 'timeout'}
        
        stepfunctions_client = get_stepfunctions_client()
        
        if callback.status in success_statuses:
            # Handle successful callback
            try:
                # Send task success to Step Functions
                stepfunctions_client.send_task_success(
                    taskToken=task_token,
                    output=json.dumps({
                        "job_id": callback.job_id,
                        "status": "completed",
                        "result": callback.result,
                        "callback_received_at": job_data.get('updated_at')
                    })
                )
                
                # Update job status in DynamoDB
                get_dynamodb_operations().update_job_status(
                    job_id=callback.job_id,
                    status=JobStatusEnum.COMPLETED,
                    result=callback.result
                )
                
                logger.info("Task completed successfully", extra={
                    "job_id": callback.job_id,
                    "task_token": task_token[:20] + "..."  # Log partial token for security
                })
                
                return {
                    "status": "success",
                    "message": "Callback processed successfully",
                    "job_id": callback.job_id,
                    "job_status": "completed"
                }
                
            except Exception as e:
                logger.error("Failed to send task success", extra={
                    "job_id": callback.job_id,
                    "error": str(e)
                })
                raise CallbackHandlerError(f"Failed to complete task: {str(e)}")
        
        elif callback.status in failure_statuses:
            # Handle failed callback
            try:
                error_details = {
                    "error_message": callback.error or f"External service reported {callback.status}",
                    "callback_status": callback.status,
                    "callback_received_at": job_data.get('updated_at')
                }
                
                # Send task failure to Step Functions
                stepfunctions_client.send_task_failure(
                    taskToken=task_token,
                    error="ExternalServiceError",
                    cause=json.dumps(error_details)
                )
                
                # Update job status in DynamoDB
                get_dynamodb_operations().update_job_status(
                    job_id=callback.job_id,
                    status=JobStatusEnum.FAILED,
                    error_details=error_details
                )
                
                logger.info("Task failed", extra={
                    "job_id": callback.job_id,
                    "error_details": error_details
                })
                
                return {
                    "status": "success",
                    "message": "Callback processed successfully",
                    "job_id": callback.job_id,
                    "job_status": "failed"
                }
                
            except Exception as e:
                logger.error("Failed to send task failure", extra={
                    "job_id": callback.job_id,
                    "error": str(e)
                })
                raise CallbackHandlerError(f"Failed to fail task: {str(e)}")
        
        else:
            # Handle unknown status
            logger.warning("Unknown callback status", extra={
                "job_id": callback.job_id,
                "status": callback.status
            })
            
            # Treat unknown status as processing update
            try:
                # Update job status to processing if not already
                current_status = JobStatusEnum(job_data.get('status', 'pending'))
                if current_status in [JobStatusEnum.PENDING, JobStatusEnum.QUEUED]:
                    get_dynamodb_operations().update_job_status(
                        job_id=callback.job_id,
                        status=JobStatusEnum.PROCESSING
                    )
                
                return {
                    "status": "success",
                    "message": "Callback received, status updated",
                    "job_id": callback.job_id,
                    "job_status": "processing"
                }
                
            except Exception as e:
                logger.error("Failed to update job status", extra={
                    "job_id": callback.job_id,
                    "error": str(e)
                })
                raise CallbackHandlerError(f"Failed to update job status: {str(e)}")
    
    except DynamoDBOperationError as e:
        # Create error context for notification
        error_context = ErrorContext(
            error_type=ErrorType.SERVICE_UNAVAILABLE,
            severity=ErrorSeverity.HIGH,
            message=f"DynamoDB operation failed for callback: {str(e)}",
            details={"job_id": callback.job_id, "error": str(e)},
            job_id=callback.job_id,
            component="CallbackHandler",
            timestamp=datetime.now(timezone.utc)
        )
        
        # Send notification
        get_notification_system().send_error_notification(error_context)
        
        logger.error("DynamoDB operation failed", extra={
            "job_id": callback.job_id,
            "error": str(e)
        })
        raise CallbackHandlerError(f"Database operation failed: {str(e)}")
    
    except Exception as e:
        # Classify and handle unexpected errors
        error_context = ErrorClassifier.classify_exception(e)
        error_context.job_id = callback.job_id
        error_context.component = "CallbackHandler"
        
        # Send notification for high severity errors
        if error_context.severity in [ErrorSeverity.HIGH, ErrorSeverity.CRITICAL]:
            get_notification_system().send_error_notification(error_context)
        
        logger.error("Unexpected error processing callback", extra={
            "job_id": callback.job_id,
            "error": str(e),
            "error_type": error_context.error_type.value
        })
        raise CallbackHandlerError(f"Unexpected error: {str(e)}")


@logger.inject_lambda_context(correlation_id_path=correlation_paths.API_GATEWAY_REST)
@tracer.capture_lambda_handler
@metrics.log_metrics(capture_cold_start_metric=True)
def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Main Lambda handler for callback processing
    
    Args:
        event: Lambda event from API Gateway
        context: Lambda context
        
    Returns:
        API Gateway response
    """
    try:
        # Log incoming event (excluding sensitive data)
        safe_event = {
            "httpMethod": event.get("httpMethod"),
            "path": event.get("path"),
            "headers": {k: v for k, v in event.get("headers", {}).items() 
                      if k.lower() not in ["authorization", "x-api-key"]},
            "requestContext": {
                "requestId": event.get("requestContext", {}).get("requestId"),
                "stage": event.get("requestContext", {}).get("stage")
            }
        }
        
        logger.info("Processing callback request", extra={"event": safe_event})
        
        # Process request through API Gateway resolver
        return app.resolve(event, context)
        
    except Exception as e:
        logger.error("Unhandled error in lambda_handler", extra={
            "error": str(e),
            "event_path": event.get("path"),
            "event_method": event.get("httpMethod")
        })
        
        metrics.add_metric(name="LambdaHandlerErrors", unit=MetricUnit.Count, value=1)
        
        return {
            "statusCode": 500,
            "headers": {
                "Content-Type": "application/json",
                "Access-Control-Allow-Origin": "*"
            },
            "body": json.dumps({
                "error": "Internal server error",
                "message": "An unexpected error occurred"
            })
        }


def validate_environment():
    """
    Validate required environment variables
    
    Raises:
        RuntimeError: If required environment variables are missing
    """
    required_vars = {
        'DYNAMODB_TABLE_NAME': DYNAMODB_TABLE_NAME,
        'AWS_REGION': AWS_REGION
    }
    
    missing_vars = [var for var, value in required_vars.items() if not value]
    
    if missing_vars:
        error_msg = f"Missing required environment variables: {', '.join(missing_vars)}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)
    
    logger.info("Environment validation passed", extra={"variables": list(required_vars.keys())})


# Validate environment on module load
try:
    validate_environment()
except RuntimeError as e:
    logger.error(f"Environment validation failed: {e}")
    # In production, you might want to raise this error
    # For development, we'll just log it