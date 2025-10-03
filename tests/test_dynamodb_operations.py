"""
Unit tests for DynamoDB operations
"""
import pytest
import boto3
from moto import mock_aws
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch, MagicMock
from botocore.exceptions import ClientError

from async_external_api_handler.dynamodb_operations import (
    DynamoDBJobOperations, 
    DynamoDBOperationError
)
from async_external_api_handler.models.job_request import JobRequest
from async_external_api_handler.models.job_status import JobStatusEnum


@pytest.fixture
def mock_dynamodb_table():
    """Create a mock DynamoDB table for testing"""
    with mock_aws():
        # Create DynamoDB resource
        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        
        # Create table
        table = dynamodb.create_table(
            TableName='AsyncJobTokens',
            KeySchema=[
                {
                    'AttributeName': 'job_id',
                    'KeyType': 'HASH'
                }
            ],
            AttributeDefinitions=[
                {
                    'AttributeName': 'job_id',
                    'AttributeType': 'S'
                },
                {
                    'AttributeName': 'status',
                    'AttributeType': 'S'
                },
                {
                    'AttributeName': 'created_at',
                    'AttributeType': 'S'
                }
            ],
            BillingMode='PAY_PER_REQUEST',
            GlobalSecondaryIndexes=[
                {
                    'IndexName': 'StatusIndex',
                    'KeySchema': [
                        {
                            'AttributeName': 'status',
                            'KeyType': 'HASH'
                        },
                        {
                            'AttributeName': 'created_at',
                            'KeyType': 'RANGE'
                        }
                    ],
                    'Projection': {
                        'ProjectionType': 'ALL'
                    }
                }
            ]
        )
        
        yield table


@pytest.fixture
def db_operations(mock_dynamodb_table):
    """Create DynamoDBJobOperations instance with mocked table"""
    return DynamoDBJobOperations(table_name='AsyncJobTokens', region_name='us-east-1')


@pytest.fixture
def sample_job_request():
    """Create a sample job request for testing"""
    return JobRequest(
        external_api_url="https://api.example.com/process",
        payload={"data": "test"},
        callback_url="https://myapp.com/callback",
        timeout_seconds=3600,
        metadata={"user_id": "123"}
    )


class TestDynamoDBJobOperations:
    """Test cases for DynamoDBJobOperations"""

    def test_store_job_token_success(self, db_operations, sample_job_request):
        """Test successful job token storage"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        result = db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request,
            status=JobStatusEnum.PENDING
        )
        
        assert result is True
        
        # Verify the item was stored
        stored_item = db_operations.get_job_token(job_id)
        assert stored_item is not None
        assert stored_item['job_id'] == job_id
        assert stored_item['task_token'] == task_token
        assert stored_item['status'] == JobStatusEnum.PENDING.value

    def test_store_job_token_duplicate_fails(self, db_operations, sample_job_request):
        """Test that storing duplicate job ID fails"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        # Store first time - should succeed
        db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request
        )
        
        # Store second time - should fail
        with pytest.raises(DynamoDBOperationError, match="already exists"):
            db_operations.store_job_token(
                job_id=job_id,
                task_token=task_token,
                request_payload=sample_job_request
            )

    def test_get_job_token_success(self, db_operations, sample_job_request):
        """Test successful job token retrieval"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        # Store job first
        db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request
        )
        
        # Retrieve job
        result = db_operations.get_job_token(job_id)
        
        assert result is not None
        assert result['job_id'] == job_id
        assert result['task_token'] == task_token
        assert result['status'] == JobStatusEnum.PENDING.value
        assert 'request_payload' in result
        assert 'created_at' in result
        assert 'updated_at' in result

    def test_get_job_token_not_found(self, db_operations):
        """Test job token retrieval for non-existent job"""
        job_id = "non-existent-job"
        
        result = db_operations.get_job_token(job_id)
        
        assert result is None

    def test_update_job_status_success(self, db_operations, sample_job_request):
        """Test successful job status update"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        # Store job first
        db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request
        )
        
        # Update status to completed with result
        result_data = {"output": "processed data"}
        success = db_operations.update_job_status(
            job_id=job_id,
            status=JobStatusEnum.COMPLETED,
            result=result_data
        )
        
        assert success is True
        
        # Verify update
        updated_job = db_operations.get_job_token(job_id)
        assert updated_job['status'] == JobStatusEnum.COMPLETED.value
        assert updated_job['result'] == result_data

    def test_update_job_status_with_error(self, db_operations, sample_job_request):
        """Test job status update with error details"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        # Store job first
        db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request
        )
        
        # Update status to failed with error
        error_details = {"error": "API timeout", "code": 500}
        success = db_operations.update_job_status(
            job_id=job_id,
            status=JobStatusEnum.FAILED,
            error_details=error_details
        )
        
        assert success is True
        
        # Verify update
        updated_job = db_operations.get_job_token(job_id)
        assert updated_job['status'] == JobStatusEnum.FAILED.value
        assert updated_job['error_details'] == error_details

    def test_update_job_status_nonexistent_job(self, db_operations):
        """Test updating status of non-existent job"""
        job_id = "non-existent-job"
        
        with pytest.raises(DynamoDBOperationError, match="does not exist"):
            db_operations.update_job_status(
                job_id=job_id,
                status=JobStatusEnum.COMPLETED
            )

    def test_get_job_status_success(self, db_operations, sample_job_request):
        """Test getting job status as JobStatus model"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        # Store job first
        db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request
        )
        
        # Get job status
        job_status = db_operations.get_job_status(job_id)
        
        assert job_status is not None
        assert job_status.job_id == job_id
        assert job_status.status == JobStatusEnum.PENDING
        assert isinstance(job_status.created_at, datetime)
        assert isinstance(job_status.updated_at, datetime)

    def test_get_job_status_not_found(self, db_operations):
        """Test getting job status for non-existent job"""
        job_id = "non-existent-job"
        
        job_status = db_operations.get_job_status(job_id)
        
        assert job_status is None

    def test_delete_job_success(self, db_operations, sample_job_request):
        """Test successful job deletion"""
        job_id = "550e8400-e29b-41d4-a716-446655440000"
        task_token = "test-task-token"
        
        # Store job first
        db_operations.store_job_token(
            job_id=job_id,
            task_token=task_token,
            request_payload=sample_job_request
        )
        
        # Delete job
        success = db_operations.delete_job(job_id)
        
        assert success is True
        
        # Verify deletion
        result = db_operations.get_job_token(job_id)
        assert result is None

    def test_delete_job_nonexistent(self, db_operations):
        """Test deleting non-existent job"""
        job_id = "non-existent-job"
        
        success = db_operations.delete_job(job_id)
        
        assert success is False

    def test_list_jobs_by_status(self, db_operations, sample_job_request):
        """Test listing jobs by status"""
        # Store multiple jobs with different statuses
        jobs = [
            ("job1", JobStatusEnum.PENDING),
            ("job2", JobStatusEnum.COMPLETED),
            ("job3", JobStatusEnum.PENDING),
            ("job4", JobStatusEnum.FAILED)
        ]
        
        for job_id, status in jobs:
            db_operations.store_job_token(
                job_id=job_id,
                task_token=f"token-{job_id}",
                request_payload=sample_job_request,
                status=status
            )
        
        # List pending jobs
        pending_jobs = db_operations.list_jobs_by_status(JobStatusEnum.PENDING)
        
        assert len(pending_jobs) == 2
        pending_job_ids = [job['job_id'] for job in pending_jobs]
        assert "job1" in pending_job_ids
        assert "job3" in pending_job_ids

    def test_serialize_deserialize_data(self, db_operations):
        """Test data serialization and deserialization"""
        # Test with complex data including floats and nested structures
        test_data = {
            "string": "test",
            "integer": 123,
            "float": 123.45,
            "nested": {
                "list": [1, 2.5, "three"],
                "dict": {"key": "value"}
            }
        }
        
        # Serialize
        serialized = db_operations._serialize_for_dynamodb(test_data)
        
        # Check that float was converted to Decimal
        assert isinstance(serialized["float"], Decimal)
        assert isinstance(serialized["nested"]["list"][1], Decimal)
        
        # Deserialize
        deserialized = db_operations._deserialize_from_dynamodb(serialized)
        
        # Check that Decimal was converted back to float
        assert isinstance(deserialized["float"], float)
        assert deserialized["float"] == 123.45
        assert isinstance(deserialized["nested"]["list"][1], float)
        assert deserialized["nested"]["list"][1] == 2.5

    @patch('async_external_api_handler.dynamodb_operations.boto3.resource')
    def test_client_error_handling(self, mock_boto3_resource, sample_job_request):
        """Test handling of AWS client errors"""
        # Mock DynamoDB to raise ClientError
        mock_table = MagicMock()
        mock_table.put_item.side_effect = ClientError(
            error_response={'Error': {'Code': 'ValidationException', 'Message': 'Test error'}},
            operation_name='PutItem'
        )
        
        mock_dynamodb = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        mock_boto3_resource.return_value = mock_dynamodb
        
        db_operations = DynamoDBJobOperations(table_name='test-table')
        
        with pytest.raises(DynamoDBOperationError):
            db_operations.store_job_token(
                job_id="test-job",
                task_token="test-token",
                request_payload=sample_job_request
            )

    def test_lazy_initialization(self):
        """Test lazy initialization of DynamoDB resources"""
        db_operations = DynamoDBJobOperations(table_name='test-table')
        
        # Resources should be None initially
        assert db_operations._dynamodb is None
        assert db_operations._table is None
        
        # Accessing properties should initialize them
        with mock_aws():
            dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
            dynamodb.create_table(
                TableName='test-table',
                KeySchema=[{'AttributeName': 'job_id', 'KeyType': 'HASH'}],
                AttributeDefinitions=[{'AttributeName': 'job_id', 'AttributeType': 'S'}],
                BillingMode='PAY_PER_REQUEST'
            )
            
            # Access properties to trigger initialization
            _ = db_operations.dynamodb
            _ = db_operations.table
            
            assert db_operations._dynamodb is not None
            assert db_operations._table is not None