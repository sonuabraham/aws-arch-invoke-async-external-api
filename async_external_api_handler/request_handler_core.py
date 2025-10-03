"""
Core request handler logic without AWS Lambda Powertools dependencies
"""
import json
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, Optional

from .models.job_request import JobRequest
from .models.job_status import JobStatusEnum
from .dynamodb_operations import DynamoDBJobOperations, DynamoDBOperationError
from .sqs_operations import SQSMessageHandler


class RequestHandlerCore:
    """
    Core request handler logic that can be tested independently
    """
    
    def __init__(self, dynamodb_table_name: str, sqs_queue_url: Optional[str] = None, aws_region: str = "us-east-1"):
        """
        Initialize the request handler core
        
        Args:
            dynamodb_table_name: Name of the DynamoDB table
            sqs_queue_url: SQS queue URL (optional)
            aws_region: AWS region
        """
        self.dynamodb_ops = DynamoDBJobOperations(dynamodb_table_name, aws_region)
        self.sqs_handler = SQSMessageHandler(sqs_queue_url, aws_region) if sqs_queue_url else None
    
    def create_job(self, request_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a new async job request
        
        Args:
            request_data: Job request data
            
        Returns:
            Dict containing job_id and status
            
        Raises:
            ValueError: If request data is invalid
            RuntimeError: If job creation fails
        """
        # Validate request using Pydantic model
        try:
            job_request = JobRequest(**request_data)
        except Exception as e:
            raise ValueError(f"Invalid request: {e}")

        # Generate unique job ID
        job_id = str(uuid.uuid4())
        
        # Generate task token (in real implementation, this would come from Step Functions)
        task_token = f"task_token_{job_id}_{int(datetime.now(timezone.utc).timestamp())}"
        
        # Store job token and request in DynamoDB
        try:
            success = self.dynamodb_ops.store_job_token(
                job_id=job_id,
                task_token=task_token,
                request_payload=job_request,
                status=JobStatusEnum.PENDING
            )
            
            if not success:
                raise RuntimeError("Failed to store job token")
                
        except DynamoDBOperationError as e:
            raise RuntimeError(f"Failed to create job: {e}")

        # Send message to SQS queue
        if self.sqs_handler:
            try:
                sqs_success = self.sqs_handler.send_job_request(job_request, job_id)
                if not sqs_success:
                    # If SQS fails, we should clean up the DynamoDB entry
                    try:
                        self.dynamodb_ops.delete_job(job_id)
                    except Exception:
                        pass  # Best effort cleanup
                    raise RuntimeError("Failed to queue job for processing")
                    
            except RuntimeError:
                # Re-raise RuntimeError without additional cleanup (already done above)
                raise
            except Exception as e:
                # Cleanup DynamoDB entry for other exceptions
                try:
                    self.dynamodb_ops.delete_job(job_id)
                except Exception:
                    pass  # Best effort cleanup
                raise RuntimeError(f"Failed to queue job for processing: {e}")

        # Return success response
        return {
            "job_id": job_id,
            "status": JobStatusEnum.PENDING.value,
            "message": "Job created successfully",
            "created_at": datetime.now(timezone.utc).isoformat()
        }

    def get_job_status(self, job_id: str) -> Dict[str, Any]:
        """
        Get job status by job ID
        
        Args:
            job_id: Job identifier
            
        Returns:
            Dict containing job status information
            
        Raises:
            ValueError: If job_id format is invalid
            RuntimeError: If job retrieval fails
        """
        # Validate job_id format (basic UUID validation)
        try:
            uuid.UUID(job_id)
        except ValueError:
            raise ValueError("Invalid job ID format")

        # Get job status from DynamoDB
        try:
            job_status = self.dynamodb_ops.get_job_status(job_id)
            
            if job_status is None:
                return {"error": "Job not found", "status_code": 404}

        except DynamoDBOperationError as e:
            raise RuntimeError(f"Failed to retrieve job status: {e}")

        # Format response
        response = {
            "job_id": job_status.job_id,
            "status": job_status.status.value,
            "created_at": job_status.created_at.isoformat(),
            "updated_at": job_status.updated_at.isoformat()
        }

        # Add result or error details if available
        if job_status.result is not None:
            response["result"] = job_status.result
        
        if job_status.error_details is not None:
            response["error_details"] = job_status.error_details

        return response

    def validate_environment(self, required_vars: Dict[str, str]) -> None:
        """
        Validate required environment variables
        
        Args:
            required_vars: Dictionary of required environment variables
            
        Raises:
            RuntimeError: If required environment variables are missing
        """
        missing_vars = [var for var, value in required_vars.items() if not value]
        
        if missing_vars:
            raise RuntimeError(f"Missing required environment variables: {missing_vars}")