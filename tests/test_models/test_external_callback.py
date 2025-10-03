"""
Unit tests for ExternalCallback model
"""
import pytest
from pydantic import ValidationError
from async_external_api_handler.models.external_callback import ExternalCallback


class TestExternalCallback:
    """Test cases for ExternalCallback model"""

    def test_valid_callback_success(self):
        """Test creating a valid successful callback"""
        callback = ExternalCallback(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status="completed",
            result={"processed_data": "example output"}
        )
        
        assert callback.job_id == "550e8400-e29b-41d4-a716-446655440000"
        assert callback.status == "completed"
        assert callback.result == {"processed_data": "example output"}
        assert callback.error is None

    def test_valid_callback_failure(self):
        """Test creating a valid failure callback"""
        callback = ExternalCallback(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status="failed",
            error="Processing failed due to invalid input"
        )
        
        assert callback.job_id == "550e8400-e29b-41d4-a716-446655440000"
        assert callback.status == "failed"
        assert callback.error == "Processing failed due to invalid input"
        assert callback.result is None

    def test_invalid_job_id_format(self):
        """Test validation of invalid job ID format"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="invalid-uuid-format",
                status="completed",
                result={"data": "test"}
            )
        
        assert "job_id must be a valid UUID" in str(exc_info.value)

    def test_empty_status_validation(self):
        """Test validation of empty status"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="",
                result={"data": "test"}
            )
        
        assert "status cannot be empty" in str(exc_info.value)

    def test_whitespace_status_validation(self):
        """Test validation of whitespace-only status"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="   ",
                result={"data": "test"}
            )
        
        assert "status cannot be empty" in str(exc_info.value)

    def test_status_normalization(self):
        """Test status normalization (trimming and lowercasing)"""
        callback = ExternalCallback(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status="  COMPLETED  ",
            result={"data": "test"}
        )
        
        assert callback.status == "completed"

    def test_success_status_without_result(self):
        """Test validation of success status without result"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="success"
            )
        
        assert "result is required for successful status" in str(exc_info.value)

    def test_completed_status_without_result(self):
        """Test validation of completed status without result"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="completed"
            )
        
        assert "result is required for successful status" in str(exc_info.value)

    def test_failure_status_without_error(self):
        """Test validation of failure status without error message"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="failed"
            )
        
        assert "error message is required for failure status" in str(exc_info.value)

    def test_error_status_without_error_message(self):
        """Test validation of error status without error message"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="error"
            )
        
        assert "error message is required for failure status" in str(exc_info.value)

    def test_success_status_with_error_message(self):
        """Test validation of success status with error message"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="success",
                result={"data": "test"},
                error="This should not be here"
            )
        
        assert "error should only be set for failure status" in str(exc_info.value)

    def test_empty_error_message_validation(self):
        """Test validation of empty error message"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="failed",
                error=""
            )
        
        assert "error message cannot be empty" in str(exc_info.value)

    def test_whitespace_error_message_validation(self):
        """Test validation of whitespace-only error message"""
        with pytest.raises(ValidationError) as exc_info:
            ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status="failed",
                error="   "
            )
        
        assert "error message cannot be empty" in str(exc_info.value)

    def test_error_message_trimming(self):
        """Test error message trimming"""
        callback = ExternalCallback(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status="failed",
            error="  Processing failed  "
        )
        
        assert callback.error == "Processing failed"

    def test_various_success_statuses(self):
        """Test various success status values"""
        success_statuses = ["success", "completed", "done", "finished"]
        
        for status in success_statuses:
            callback = ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=status,
                result={"data": "test"}
            )
            assert callback.status == status

    def test_various_failure_statuses(self):
        """Test various failure status values"""
        failure_statuses = ["error", "failed", "failure", "timeout"]
        
        for status in failure_statuses:
            callback = ExternalCallback(
                job_id="550e8400-e29b-41d4-a716-446655440000",
                status=status,
                error="Test error message"
            )
            assert callback.status == status

    def test_json_serialization(self):
        """Test JSON serialization of external callback"""
        callback = ExternalCallback(
            job_id="550e8400-e29b-41d4-a716-446655440000",
            status="completed",
            result={"processed_data": "example output"}
        )
        
        json_data = callback.model_dump()
        assert json_data["job_id"] == "550e8400-e29b-41d4-a716-446655440000"
        assert json_data["status"] == "completed"
        assert json_data["result"] == {"processed_data": "example output"}
        assert json_data["error"] is None