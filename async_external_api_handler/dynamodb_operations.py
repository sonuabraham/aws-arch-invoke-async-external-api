"""
DynamoDB operations for job token storage and retrieval
"""
import json
import logging
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List
from decimal import Decimal
import boto3
from botocore.exceptions import ClientError, BotoCoreError
from .models.job_status import JobStatus, JobStatusEnum
from .models.job_request import JobRequest

logger = logging.getLogger(__name__)


class DynamoDBJobOperations:
    """
    Class for handling DynamoDB operations for job token storage and retrieval
    """

    def __init__(self, table_name: str, region_name: str = "us-east-1"):
        """
        Initialize DynamoDB operations
        
        Args:
            table_name: Name of the DynamoDB table
            region_name: AWS region name
        """
        self.table_name = table_name
        self.region_name = region_name
        self._dynamodb = None
        self._table = None

    @property
    def dynamodb(self):
        """Lazy initialization of DynamoDB resource"""
        if self._dynamodb is None:
            self._dynamodb = boto3.resource('dynamodb', region_name=self.region_name)
        return self._dynamodb

    @property
    def table(self):
        """Lazy initialization of DynamoDB table"""
        if self._table is None:
            self._table = self.dynamodb.Table(self.table_name)
        return self._table

    def store_job_token(
        self, 
        job_id: str, 
        task_token: str, 
        request_payload: JobRequest,
        status: JobStatusEnum = JobStatusEnum.PENDING
    ) -> bool:
        """
        Store job token and request payload in DynamoDB
        
        Args:
            job_id: Unique job identifier
            task_token: Step Functions task token
            request_payload: Original job request
            status: Initial job status
            
        Returns:
            bool: True if successful, False otherwise
            
        Raises:
            DynamoDBOperationError: If operation fails
        """
        try:
            current_time = datetime.now(timezone.utc).isoformat()
            
            # Convert Pydantic model to dict and handle special types
            payload_dict = self._serialize_for_dynamodb(request_payload.model_dump())
            
            item = {
                'job_id': job_id,
                'task_token': task_token,
                'request_payload': payload_dict,
                'status': status.value,
                'created_at': current_time,
                'updated_at': current_time,
                'ttl': int((datetime.now(timezone.utc).timestamp() + 604800))  # 7 days TTL
            }
            
            # Use condition expression to prevent overwriting existing jobs
            response = self.table.put_item(
                Item=item,
                ConditionExpression='attribute_not_exists(job_id)'
            )
            
            logger.info(f"Successfully stored job token for job_id: {job_id}")
            return True
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ConditionalCheckFailedException':
                logger.error(f"Job {job_id} already exists")
                raise DynamoDBOperationError(f"Job {job_id} already exists")
            else:
                logger.error(f"Failed to store job token for {job_id}: {e}")
                raise DynamoDBOperationError(f"Failed to store job token: {e}")
        except Exception as e:
            logger.error(f"Unexpected error storing job token for {job_id}: {e}")
            raise DynamoDBOperationError(f"Unexpected error: {e}")

    def get_job_token(self, job_id: str) -> Optional[Dict[str, Any]]:
        """
        Retrieve job token and associated data by job ID
        
        Args:
            job_id: Job identifier
            
        Returns:
            Dict containing job data or None if not found
            
        Raises:
            DynamoDBOperationError: If operation fails
        """
        try:
            response = self.table.get_item(
                Key={'job_id': job_id}
            )
            
            if 'Item' not in response:
                logger.info(f"Job {job_id} not found")
                return None
            
            item = response['Item']
            # Convert DynamoDB types back to Python types
            item = self._deserialize_from_dynamodb(item)
            
            logger.info(f"Successfully retrieved job token for job_id: {job_id}")
            return item
            
        except ClientError as e:
            logger.error(f"Failed to get job token for {job_id}: {e}")
            raise DynamoDBOperationError(f"Failed to get job token: {e}")
        except Exception as e:
            logger.error(f"Unexpected error getting job token for {job_id}: {e}")
            raise DynamoDBOperationError(f"Unexpected error: {e}")

    def update_job_status(
        self, 
        job_id: str, 
        status: JobStatusEnum,
        result: Optional[Dict[str, Any]] = None,
        error_details: Optional[Dict[str, Any]] = None
    ) -> bool:
        """
        Update job status and optionally result or error details
        
        Args:
            job_id: Job identifier
            status: New job status
            result: Job result (for completed jobs)
            error_details: Error details (for failed jobs)
            
        Returns:
            bool: True if successful, False otherwise
            
        Raises:
            DynamoDBOperationError: If operation fails
        """
        try:
            current_time = datetime.now(timezone.utc).isoformat()
            
            # Build update expression dynamically
            update_expression = "SET #status = :status, updated_at = :updated_at"
            expression_attribute_names = {'#status': 'status'}
            expression_attribute_values = {
                ':status': status.value,
                ':updated_at': current_time
            }
            
            if result is not None:
                update_expression += ", #result = :result"
                expression_attribute_names['#result'] = 'result'
                expression_attribute_values[':result'] = self._serialize_for_dynamodb(result)
            
            if error_details is not None:
                update_expression += ", error_details = :error_details"
                expression_attribute_values[':error_details'] = self._serialize_for_dynamodb(error_details)
            
            response = self.table.update_item(
                Key={'job_id': job_id},
                UpdateExpression=update_expression,
                ExpressionAttributeNames=expression_attribute_names,
                ExpressionAttributeValues=expression_attribute_values,
                ConditionExpression='attribute_exists(job_id)',
                ReturnValues='UPDATED_NEW'
            )
            
            logger.info(f"Successfully updated job status for job_id: {job_id} to {status.value}")
            return True
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ConditionalCheckFailedException':
                logger.error(f"Job {job_id} does not exist")
                raise DynamoDBOperationError(f"Job {job_id} does not exist")
            else:
                logger.error(f"Failed to update job status for {job_id}: {e}")
                raise DynamoDBOperationError(f"Failed to update job status: {e}")
        except Exception as e:
            logger.error(f"Unexpected error updating job status for {job_id}: {e}")
            raise DynamoDBOperationError(f"Unexpected error: {e}")

    def get_job_status(self, job_id: str) -> Optional[JobStatus]:
        """
        Get job status as a JobStatus model
        
        Args:
            job_id: Job identifier
            
        Returns:
            JobStatus model or None if not found
            
        Raises:
            DynamoDBOperationError: If operation fails
        """
        try:
            job_data = self.get_job_token(job_id)
            if job_data is None:
                return None
            
            # Convert to JobStatus model
            job_status = JobStatus(
                job_id=job_data['job_id'],
                status=JobStatusEnum(job_data['status']),
                created_at=datetime.fromisoformat(job_data['created_at'].replace('Z', '+00:00')),
                updated_at=datetime.fromisoformat(job_data['updated_at'].replace('Z', '+00:00')),
                result=job_data.get('result'),
                error_details=job_data.get('error_details')
            )
            
            return job_status
            
        except Exception as e:
            logger.error(f"Failed to get job status for {job_id}: {e}")
            raise DynamoDBOperationError(f"Failed to get job status: {e}")

    def delete_job(self, job_id: str) -> bool:
        """
        Delete job record from DynamoDB
        
        Args:
            job_id: Job identifier
            
        Returns:
            bool: True if successful, False otherwise
            
        Raises:
            DynamoDBOperationError: If operation fails
        """
        try:
            response = self.table.delete_item(
                Key={'job_id': job_id},
                ConditionExpression='attribute_exists(job_id)',
                ReturnValues='ALL_OLD'
            )
            
            logger.info(f"Successfully deleted job: {job_id}")
            return True
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ConditionalCheckFailedException':
                logger.warning(f"Job {job_id} does not exist for deletion")
                return False
            else:
                logger.error(f"Failed to delete job {job_id}: {e}")
                raise DynamoDBOperationError(f"Failed to delete job: {e}")
        except Exception as e:
            logger.error(f"Unexpected error deleting job {job_id}: {e}")
            raise DynamoDBOperationError(f"Unexpected error: {e}")

    def list_jobs_by_status(self, status: JobStatusEnum, limit: int = 100) -> List[Dict[str, Any]]:
        """
        List jobs by status using GSI
        
        Args:
            status: Job status to filter by
            limit: Maximum number of jobs to return
            
        Returns:
            List of job records
            
        Raises:
            DynamoDBOperationError: If operation fails
        """
        try:
            response = self.table.query(
                IndexName='StatusIndex',
                KeyConditionExpression='#status = :status',
                ExpressionAttributeNames={'#status': 'status'},
                ExpressionAttributeValues={':status': status.value},
                Limit=limit,
                ScanIndexForward=False  # Most recent first
            )
            
            items = [self._deserialize_from_dynamodb(item) for item in response.get('Items', [])]
            logger.info(f"Retrieved {len(items)} jobs with status {status.value}")
            return items
            
        except ClientError as e:
            logger.error(f"Failed to list jobs by status {status.value}: {e}")
            raise DynamoDBOperationError(f"Failed to list jobs by status: {e}")
        except Exception as e:
            logger.error(f"Unexpected error listing jobs by status {status.value}: {e}")
            raise DynamoDBOperationError(f"Unexpected error: {e}")

    def _serialize_for_dynamodb(self, data: Any) -> Any:
        """
        Convert Python data types to DynamoDB compatible types
        
        Args:
            data: Data to serialize
            
        Returns:
            DynamoDB compatible data
        """
        # Import here to avoid circular imports
        from pydantic import HttpUrl
        
        if isinstance(data, dict):
            return {k: self._serialize_for_dynamodb(v) for k, v in data.items()}
        elif isinstance(data, list):
            return [self._serialize_for_dynamodb(item) for item in data]
        elif isinstance(data, float):
            return Decimal(str(data))
        elif isinstance(data, datetime):
            return data.isoformat()
        elif isinstance(data, HttpUrl):
            return str(data)
        elif hasattr(data, '__str__') and not isinstance(data, (int, bool)):
            # Handle other Pydantic types and custom objects by converting to string
            return str(data)
        else:
            return data

    def _deserialize_from_dynamodb(self, data: Any) -> Any:
        """
        Convert DynamoDB types back to Python types
        
        Args:
            data: DynamoDB data to deserialize
            
        Returns:
            Python compatible data
        """
        if isinstance(data, dict):
            return {k: self._deserialize_from_dynamodb(v) for k, v in data.items()}
        elif isinstance(data, list):
            return [self._deserialize_from_dynamodb(item) for item in data]
        elif isinstance(data, Decimal):
            return float(data)
        else:
            return data


class DynamoDBOperationError(Exception):
    """Custom exception for DynamoDB operation errors"""
    pass