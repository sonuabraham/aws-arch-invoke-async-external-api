"""
Unit tests for JobRequest model
"""
import pytest
from pydantic import ValidationError
from async_external_api_handler.models.job_request import JobRequest


class TestJobRequest:
    """Test cases for JobRequest model"""

    def test_valid_job_request(self):
        """Test creating a valid job request"""
        job_request = JobRequest(
            external_api_url="https://api.example.com/process",
            payload={"data": "test"},
            callback_url="https://myapp.com/callback",
            timeout_seconds=3600,
            metadata={"user_id": "123"}
        )
        
        assert str(job_request.external_api_url) == "https://api.example.com/process"
        assert job_request.payload == {"data": "test"}
        assert str(job_request.callback_url) == "https://myapp.com/callback"
        assert job_request.timeout_seconds == 3600
        assert job_request.metadata == {"user_id": "123"}

    def test_job_request_with_defaults(self):
        """Test job request with default values"""
        job_request = JobRequest(
            external_api_url="https://api.example.com/process",
            payload={"data": "test"},
            callback_url="https://myapp.com/callback"
        )
        
        assert job_request.timeout_seconds == 86400  # 24 hours default
        assert job_request.metadata is None

    def test_invalid_external_api_url(self):
        """Test validation of invalid external API URL"""
        with pytest.raises(ValidationError) as exc_info:
            JobRequest(
                external_api_url="not-a-valid-url",
                payload={"data": "test"},
                callback_url="https://myapp.com/callback"
            )
        
        assert "Input should be a valid URL" in str(exc_info.value)

    def test_invalid_callback_url(self):
        """Test validation of invalid callback URL"""
        with pytest.raises(ValidationError) as exc_info:
            JobRequest(
                external_api_url="https://api.example.com/process",
                payload={"data": "test"},
                callback_url="invalid-callback-url"
            )
        
        assert "Input should be a valid URL" in str(exc_info.value)

    def test_empty_payload_validation(self):
        """Test validation of empty payload"""
        with pytest.raises(ValidationError) as exc_info:
            JobRequest(
                external_api_url="https://api.example.com/process",
                payload={},
                callback_url="https://myapp.com/callback"
            )
        
        assert "Payload cannot be empty" in str(exc_info.value)

    def test_timeout_validation_minimum(self):
        """Test timeout minimum validation"""
        with pytest.raises(ValidationError) as exc_info:
            JobRequest(
                external_api_url="https://api.example.com/process",
                payload={"data": "test"},
                callback_url="https://myapp.com/callback",
                timeout_seconds=30  # Less than minimum 60
            )
        
        assert "Input should be greater than or equal to 60" in str(exc_info.value)

    def test_timeout_validation_maximum(self):
        """Test timeout maximum validation"""
        with pytest.raises(ValidationError) as exc_info:
            JobRequest(
                external_api_url="https://api.example.com/process",
                payload={"data": "test"},
                callback_url="https://myapp.com/callback",
                timeout_seconds=700000  # More than maximum 604800
            )
        
        assert "Input should be less than or equal to 604800" in str(exc_info.value)

    def test_metadata_size_validation(self):
        """Test metadata size validation"""
        large_metadata = {"key" + str(i): "value" * 100 for i in range(100)}
        
        with pytest.raises(ValidationError) as exc_info:
            JobRequest(
                external_api_url="https://api.example.com/process",
                payload={"data": "test"},
                callback_url="https://myapp.com/callback",
                metadata=large_metadata
            )
        
        assert "Metadata size cannot exceed 10KB" in str(exc_info.value)

    def test_json_serialization(self):
        """Test JSON serialization of job request"""
        job_request = JobRequest(
            external_api_url="https://api.example.com/process",
            payload={"data": "test"},
            callback_url="https://myapp.com/callback",
            timeout_seconds=3600
        )
        
        json_data = job_request.model_dump()
        assert str(json_data["external_api_url"]) == "https://api.example.com/process"
        assert json_data["payload"] == {"data": "test"}
        assert str(json_data["callback_url"]) == "https://myapp.com/callback"
        assert json_data["timeout_seconds"] == 3600