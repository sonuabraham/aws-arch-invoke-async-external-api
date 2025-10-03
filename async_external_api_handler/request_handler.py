"""
Lambda function for handling async external API requests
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
        def get(self, path): 
            def decorator(func): return func
            return decorator
        def resolve(self, event, context):
            self.current_event = MockEvent(event)
            # Simple routing for testing
            if event.get("httpMethod") == "POST" and event.get("path") == "/jobs":
                return create_job()
            elif event.get("httpMethod") == "GET" and "/jobs/" in event.get("path", ""):
                job_id = event.get("pathParameters", {}).get("job_id")
                return get_job_status(job_id)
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

from .request_handler_core import RequestHandlerCore

# Initialize AWS Lambda Powertools
if POWERTOOLS_AVAILABLE:
    logger = Logger(service="RequestHandler")
    # Use disabled tracer to avoid X-Ray dependency
    tracer = Tracer(disabled=True)
    metrics = Metrics(namespace="AsyncExternalApiHandler", service="RequestHandler")
    app = APIGatewayRestResolver()
else:
    logger = Logger()
    tracer = Tracer()
    metrics = Metrics()
    app = APIGatewayRestResolver()

# Environment variables
DYNAMODB_TABLE_NAME = os.environ.get('DYNAMODB_TABLE_NAME', 'AsyncJobTokens')
SQS_QUEUE_URL = os.environ.get('SQS_QUEUE_URL')
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')

# Initialize core handler (will be initialized when needed)
core_handler = None

def get_core_handler():
    global core_handler
    if core_handler is None:
        core_handler = RequestHandlerCore(DYNAMODB_TABLE_NAME, SQS_QUEUE_URL, AWS_REGION)
    return core_handler


class RequestHandlerError(Exception):
    """Custom exception for request handler errors"""
    pass


@app.post("/jobs")
@tracer.capture_method
def create_job():
    """
    Create a new async job request
    
    Returns:
        Dict containing job_id and status
    """
    try:
        # Parse request body
        request_body = app.current_event.json_body
        if not request_body:
            raise BadRequestError("Request body is required")

        logger.info("Processing new job request", extra={
            "external_api_url": request_body.get("external_api_url"),
            "timeout_seconds": request_body.get("timeout_seconds")
        })

        # Use core handler to create job
        try:
            response = get_core_handler().create_job(request_body)
            
            # Record metrics
            metrics.add_metric(name="JobsCreated", unit=MetricUnit.Count, value=1)
            metrics.add_metadata(key="job_id", value=response["job_id"])

            logger.info("Job created successfully", extra={
                "job_id": response["job_id"],
                "status": response["status"]
            })

            return response
            
        except ValueError as e:
            logger.error("Request validation failed", extra={"error": str(e)})
            raise BadRequestError(str(e))
        except RuntimeError as e:
            logger.error("Job creation failed", extra={"error": str(e)})
            raise InternalServerError(str(e))

    except BadRequestError:
        metrics.add_metric(name="BadRequests", unit=MetricUnit.Count, value=1)
        raise
    except InternalServerError:
        metrics.add_metric(name="InternalErrors", unit=MetricUnit.Count, value=1)
        raise
    except Exception as e:
        logger.error("Unexpected error in create_job", extra={"error": str(e)})
        metrics.add_metric(name="UnexpectedErrors", unit=MetricUnit.Count, value=1)
        raise InternalServerError("An unexpected error occurred")


@app.get("/jobs/<job_id>")
@tracer.capture_method
def get_job_status(job_id: str):
    """
    Get job status by job ID
    
    Args:
        job_id: Job identifier
        
    Returns:
        Dict containing job status information
    """
    try:
        logger.info("Retrieving job status", extra={"job_id": job_id})

        # Use core handler to get job status
        try:
            response = get_core_handler().get_job_status(job_id)
            
            # Handle not found case
            if "error" in response and response.get("status_code") == 404:
                logger.info("Job not found", extra={"job_id": job_id})
                metrics.add_metric(name="JobsNotFound", unit=MetricUnit.Count, value=1)
                return {"error": "Job not found"}, 404

            # Record metrics
            metrics.add_metric(name="StatusQueries", unit=MetricUnit.Count, value=1)
            metrics.add_metadata(key="job_id", value=job_id)
            metrics.add_metadata(key="status", value=response["status"])

            logger.info("Job status retrieved successfully", extra={
                "job_id": job_id,
                "status": response["status"]
            })

            return response
            
        except ValueError as e:
            logger.error("Invalid job ID", extra={"job_id": job_id, "error": str(e)})
            raise BadRequestError(str(e))
        except RuntimeError as e:
            logger.error("Failed to retrieve job status", extra={"job_id": job_id, "error": str(e)})
            raise InternalServerError(str(e))

    except BadRequestError:
        metrics.add_metric(name="BadRequests", unit=MetricUnit.Count, value=1)
        raise
    except InternalServerError:
        metrics.add_metric(name="InternalErrors", unit=MetricUnit.Count, value=1)
        raise
    except Exception as e:
        logger.error("Unexpected error in get_job_status", extra={
            "job_id": job_id,
            "error": str(e)
        })
        metrics.add_metric(name="UnexpectedErrors", unit=MetricUnit.Count, value=1)
        raise InternalServerError("An unexpected error occurred")


@logger.inject_lambda_context(correlation_id_path=correlation_paths.API_GATEWAY_REST)
@tracer.capture_lambda_handler
@metrics.log_metrics(capture_cold_start_metric=True)
def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Main Lambda handler for request processing
    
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
        
        logger.info("Processing request", extra={"event": safe_event})
        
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
        'DYNAMODB_TABLE_NAME': DYNAMODB_TABLE_NAME
    }
    
    get_core_handler().validate_environment(required_vars)
    
    if not SQS_QUEUE_URL:
        logger.warning("SQS_QUEUE_URL not configured, jobs will be stored but not queued")


# Validate environment on module load
try:
    validate_environment()
except RuntimeError as e:
    logger.error(f"Environment validation failed: {e}")
    # In production, you might want to raise this error
    # For development, we'll just log it