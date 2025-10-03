"""
Unit tests for JobStatus model
"""
import pytest
from datetime import datetime, timedelta
from pydantic import ValidationError
from async_external_api_handler.models.job_status import JobStatus, JobStatusEnum


class TestJobStatus:
    """Test cases for JobStatus model"""

    def test_valid_job_status_pending(self):
        """Test creating a valid pending job status"""
        now = datetime.utcnow()
        job_status = JobStatus(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status=JobStatusEnum.PENDING,
            created_at=now,
            updated_at=now
        )
        
        assert job_status.job_id == "550e8400-e29b-41d4-a716-446655440000"
        assert job_status.status == JobStatusEnum.PENDING
        assert job_status.created_at == now
        assert job_status.updated_at == now
        assert job_status.result is None
        assert job_status.error_details is None

    def test_valid_job_status_completed(self):
        """Test creating a valid completed job status"""
        now = datetime.utcnow()
        result = {"output": "processed data"}
        
        job_status = JobStatus(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status=JobStatusEnum.COMPLETED,
            created_at=now,
            updated_at=now,
            result=result
        )
        
        assert job_status.status == JobStatusEnum.COMPLETED
        assert job_status.result == result
        assert job_status.error_details is None

    def test_valid_job_status_failed(self):
        """Test creating a valid failed job status"""
        now = datetime.utcnow()
        error_details = {"error": "API call failed", "code": 500}
        
        job_status = JobStatus(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status=JobStatusEnum.FAILED,
            created_at=now,
            updated_at=now,
            error_details=error_details
        )
        
        assert job_status.status == JobStatusEnum.FAILED
        assert job_status.error_details == error_details
        assert job_status.result is None

    def test_invalid_job_id_format(self):
        """Test validation of invalid job ID format"""
        now = datetime.utcnow()
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="invalid-uuid",
                status=JobStatusEnum.PENDING,
                created_at=now,
                updated_at=now
            )
        
        assert "job_id must be a valid UUID" in str(exc_info.value)

    def test_updated_at_before_created_at(self):
        """Test validation when updated_at is before created_at"""
        now = datetime.utcnow()
        earlier = now - timedelta(hours=1)
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=JobStatusEnum.PENDING,
                created_at=now,
                updated_at=earlier
            )
        
        assert "updated_at cannot be before created_at" in str(exc_info.value)

    def test_completed_status_without_result(self):
        """Test validation of completed status without result"""
        now = datetime.utcnow()
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=JobStatusEnum.COMPLETED,
                created_at=now,
                updated_at=now
            )
        
        assert "result is required when status is completed" in str(exc_info.value)

    def test_pending_status_with_result(self):
        """Test validation of pending status with result"""
        now = datetime.utcnow()
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=JobStatusEnum.PENDING,
                created_at=now,
                updated_at=now,
                result={"output": "data"}
            )
        
        assert "result should only be set when status is completed" in str(exc_info.value)

    def test_failed_status_without_error_details(self):
        """Test validation of failed status without error details"""
        now = datetime.utcnow()
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=JobStatusEnum.FAILED,
                created_at=now,
                updated_at=now
            )
        
        assert "error_details is required when status is failed or timeout" in str(exc_info.value)

    def test_timeout_status_without_error_details(self):
        """Test validation of timeout status without error details"""
        now = datetime.utcnow()
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=JobStatusEnum.TIMEOUT,
                created_at=now,
                updated_at=now
            )
        
        assert "error_details is required when status is failed or timeout" in str(exc_info.value)

    def test_pending_status_with_error_details(self):
        """Test validation of pending status with error details"""
        now = datetime.utcnow()
        
        with pytest.raises(ValidationError) as exc_info:
            JobStatus(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=JobStatusEnum.PENDING,
                created_at=now,
                updated_at=now,
                error_details={"error": "some error"}
            )
        
        assert "error_details should only be set when status is failed or timeout" in str(exc_info.value)

    def test_job_status_enum_values(self):
        """Test all JobStatusEnum values"""
        assert JobStatusEnum.PENDING == "pending"
        assert JobStatusEnum.QUEUED == "queued"
        assert JobStatusEnum.PROCESSING == "processing"
        assert JobStatusEnum.COMPLETED == "completed"
        assert JobStatusEnum.FAILED == "failed"
        assert JobStatusEnum.TIMEOUT == "timeout"

    def test_json_serialization(self):
        """Test JSON serialization of job status"""
        now = datetime.utcnow()
        job_status = JobStatus(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status=JobStatusEnum.COMPLETED,
            created_at=now,
            updated_at=now,
            result={"output": "data"}
        )
        
        json_data = job_status.model_dump()
        assert json_data["job_id"] == "550e8400-e29b-41d4-a716-446655440000"
        assert json_data["status"] == "completed"
        assert json_data["result"] == {"output": "data"}