"""
Status query Lambda function for retrieving job status
"""
import json
import logging
import os
from typing import Dict, Any, Optional
from datetime import datetime

from aws_lambda_powertools import Logger, Tracer, Metrics
from aws_lambda_powertools.logging import correlation_paths
from aws_lambda_powertools.metrics import MetricUnit
from aws_lambda_powertools.event_handler import APIGatewayRestResolver
from aws_lambda_powertools.event_handler.exceptions import (
    BadRequestError,
    NotFoundError,
    InternalServerError
)

from .dynamodb_operations import DynamoDBJobOperations, DynamoDBOperationError
from .models.job_status import JobStatus, JobStatusEnum

# Initialize AWS Lambda Powertools
logger = Logger()
tracer = Tracer()
metrics = Metrics()
app = APIGatewayRestResolver()

# Environment variables with defaults for testing
DYNAMODB_TABLE_NAME = os.environ.get('DYNAMODB_TABLE_NAME', 'AsyncJobTokens')
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')

# Global variables for dependency injection
_dynamodb_operations = None


def get_dynamodb_operations() -> DynamoDBJobOperations:
    """
    Get DynamoDB operations instance (singleton pattern for Lambda reuse)
    
    Returns:
        DynamoDBJobOperations: Configured DynamoDB operations instance
    """
    global _dynamodb_operations
    if _dynamodb_operations is None:
        _dynamodb_operations = DynamoDBJobOperations(
            table_name=DYNAMODB_TABLE_NAME,
            region_name=AWS_REGION
        )
    return _dynamodb_operations


def validate_environment():
    """
    Validate required environment variables
    
    Raises:
        RuntimeError: If required environment variables are missing
    """
    missing_vars = []
    
    if not DYNAMODB_TABLE_NAME:
        missing_vars.append('DYNAMODB_TABLE_NAME')
    if not AWS_REGION:
        missing_vars.append('AWS_REGION')
    
    if missing_vars:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing_vars)}")


@tracer.capture_method
def get_job_status(job_id: str) -> Dict[str, Any]:
    """
    Retrieve job status from DynamoDB
    
    Args:
        job_id: Job identifier
        
    Returns:
        Dict containing job status information
        
    Raises:
        StatusQueryError: If status retrieval fails
        NotFoundError: If job is not found
    """
    try:
        logger.info(f"Retrieving status for job: {job_id}")
        
        # Get DynamoDB operations
        db_ops = get_dynamodb_operations()
        
        # Retrieve job status
        job_status = db_ops.get_job_status(job_id)
        
        if job_status is None:
            logger.warning(f"Job not found: {job_id}")
            raise NotFoundError(f"Job {job_id} not found")
        
        # Format response based on job status
        response = format_status_response(job_status)
        
        logger.info(f"Successfully retrieved status for job: {job_id}, status: {job_status.status}")
        
        # Record metrics
        metrics.add_metric(name="StatusQuerySuccess", unit=MetricUnit.Count, value=1)
        metrics.add_metadata(key="job_status", value=job_status.status.value)
        
        return response
        
    except NotFoundError:
        # Re-raise NotFoundError as-is
        metrics.add_metric(name="StatusQueryNotFound", unit=MetricUnit.Count, value=1)
        raise
    except DynamoDBOperationError as e:
        logger.error(f"Database operation failed for job {job_id}: {e}")
        metrics.add_metric(name="StatusQueryDatabaseError", unit=MetricUnit.Count, value=1)
        raise StatusQueryError(f"Database operation failed: {e}")
    except Exception as e:
        logger.error(f"Unexpected error retrieving status for job {job_id}: {e}")
        metrics.add_metric(name="StatusQueryUnexpectedError", unit=MetricUnit.Count, value=1)
        raise StatusQueryError(f"Unexpected error: {e}")


@tracer.capture_method
def format_status_response(job_status: JobStatus) -> Dict[str, Any]:
    """
    Format job status for API response
    
    Args:
        job_status: JobStatus model instance
        
    Returns:
        Dict containing formatted status response
    """
    response = {
        "job_id": job_status.job_id,
        "status": job_status.status.value,
        "created_at": job_status.created_at.isoformat(),
        "updated_at": job_status.updated_at.isoformat()
    }
    
    # Add result for completed jobs
    if job_status.status == JobStatusEnum.COMPLETED and job_status.result:
        response["result"] = job_status.result
    
    # Add error details for failed jobs
    if job_status.status in {JobStatusEnum.FAILED, JobStatusEnum.TIMEOUT} and job_status.error_details:
        response["error_details"] = job_status.error_details
    
    # Add estimated completion time for in-progress jobs
    if job_status.status in {JobStatusEnum.PENDING, JobStatusEnum.QUEUED, JobStatusEnum.PROCESSING}:
        response["estimated_completion"] = estimate_completion_time(job_status)
    
    return response


def estimate_completion_time(job_status: JobStatus) -> Optional[str]:
    """
    Estimate completion time for in-progress jobs
    
    Args:
        job_status: JobStatus model instance
        
    Returns:
        ISO format timestamp string or None if cannot estimate
    """
    try:
        # Simple estimation based on job age and status
        # This is a placeholder implementation - in production you might use
        # historical data, queue metrics, etc.
        
        now = datetime.now(job_status.created_at.tzinfo)
        job_age = (now - job_status.created_at).total_seconds()
        
        # Rough estimates based on status
        if job_status.status == JobStatusEnum.PENDING:
            # Assume 5 minutes for pending jobs
            estimated_seconds = 300
        elif job_status.status == JobStatusEnum.QUEUED:
            # Assume 10 minutes for queued jobs
            estimated_seconds = 600
        elif job_status.status == JobStatusEnum.PROCESSING:
            # Assume 15 minutes for processing jobs
            estimated_seconds = 900
        else:
            return None
        
        # Adjust based on how long job has been running
        remaining_seconds = max(0, estimated_seconds - job_age)
        estimated_completion = now.timestamp() + remaining_seconds
        
        return datetime.fromtimestamp(estimated_completion, tz=job_status.created_at.tzinfo).isoformat()
        
    except Exception as e:
        logger.warning(f"Failed to estimate completion time: {e}")
        return None


@app.get("/jobs/<job_id>")
@tracer.capture_lambda_handler
@logger.inject_lambda_context(correlation_id_path=correlation_paths.API_GATEWAY_REST)
def handle_status_query(job_id: str) -> Dict[str, Any]:
    """
    Handle job status query API request
    
    Args:
        job_id: Job identifier from URL path
        
    Returns:
        Dict containing job status information
        
    Raises:
        BadRequestError: If job_id format is invalid
        NotFoundError: If job is not found
        InternalServerError: If processing fails
    """
    try:
        # Validate job ID format
        if not job_id or not job_id.strip():
            raise BadRequestError("Job ID is required")
        
        # Validate UUID format
        import uuid
        try:
            uuid.UUID(job_id)
        except ValueError:
            raise BadRequestError("Job ID must be a valid UUID")
        
        # Get job status
        status_response = get_job_status(job_id)
        
        return {
            "status": "success",
            "data": status_response
        }
        
    except (BadRequestError, NotFoundError):
        # Re-raise API Gateway exceptions as-is
        raise
    except StatusQueryError as e:
        logger.error(f"Status query error: {e}")
        raise InternalServerError("Failed to retrieve job status")
    except Exception as e:
        logger.error(f"Unexpected error in status query handler: {e}")
        raise InternalServerError("Internal server error")


@logger.inject_lambda_context(correlation_id_path=correlation_paths.API_GATEWAY_REST)
@tracer.capture_lambda_handler
@metrics.log_metrics
def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    AWS Lambda handler function for status query
    
    Args:
        event: API Gateway event
        context: Lambda context
        
    Returns:
        API Gateway response
    """
    try:
        # Validate environment
        validate_environment()
        
        # Filter sensitive data from logs
        filtered_event = filter_sensitive_data(event)
        logger.info("Processing status query request", extra={"event": filtered_event})
        
        # Process request through API Gateway resolver
        return app.resolve(event, context)
        
    except Exception as e:
        logger.error(f"Unhandled error in lambda handler: {e}")
        
        # Return generic error response
        return {
            "statusCode": 500,
            "headers": {
                "Content-Type": "application/json",
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Headers": "Content-Type,X-Amz-Date,Authorization,X-Api-Key,X-Amz-Security-Token",
                "Access-Control-Allow-Methods": "GET,OPTIONS"
            },
            "body": json.dumps({
                "status": "error",
                "message": "Internal server error"
            })
        }


def filter_sensitive_data(event: Dict[str, Any]) -> Dict[str, Any]:
    """
    Filter sensitive data from event for logging
    
    Args:
        event: Original event
        
    Returns:
        Event with sensitive data filtered
    """
    filtered_event = event.copy()
    
    # Filter sensitive headers
    if "headers" in filtered_event:
        headers = filtered_event["headers"].copy()
        sensitive_headers = ["authorization", "x-api-key", "cookie"]
        
        for header in sensitive_headers:
            if header in headers:
                headers[header] = "[FILTERED]"
            # Also check lowercase versions
            if header.lower() in headers:
                headers[header.lower()] = "[FILTERED]"
        
        filtered_event["headers"] = headers
    
    return filtered_event


class StatusQueryError(Exception):
    """Custom exception for status query errors"""
    pass