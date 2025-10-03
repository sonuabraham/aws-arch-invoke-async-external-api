"""
External Callback data model with validation
"""
from typing import Dict, Any, Optional
from pydantic import BaseModel, Field, field_validator, model_validator, ConfigDict
import uuid


class ExternalCallback(BaseModel):
    """
    Model for external service callbacks
    """
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "status": "completed",
                "result": {"processed_data": "example output"},
                "error": None
            }
        }
    )

    job_id: str = Field(
        ...,
        description="Job ID that this callback relates to"
    )
    status: str = Field(
        ...,
        description="Status reported by external service"
    )
    result: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Result data from external service (if successful)"
    )
    error: Optional[str] = Field(
        default=None,
        description="Error message from external service (if failed)"
    )

    @field_validator('job_id')
    @classmethod
    def validate_job_id_format(cls, v):
        """Ensure job_id is a valid UUID format"""
        try:
            uuid.UUID(v)
        except ValueError:
            raise ValueError("job_id must be a valid UUID")
        return v

    @field_validator('status')
    @classmethod
    def validate_status_not_empty(cls, v):
        """Ensure status is not empty"""
        if not v or not v.strip():
            raise ValueError("status cannot be empty")
        return v.strip().lower()

    @field_validator('error')
    @classmethod
    def validate_error_not_empty_when_present(cls, v):
        """Ensure error message is not empty when present"""
        if v is not None and not v.strip():
            raise ValueError("error message cannot be empty")
        return v.strip() if v else v

    @model_validator(mode='after')
    def validate_status_constraints(self):
        """Validate status-dependent constraints"""
        success_statuses = {'success', 'completed', 'done', 'finished'}
        failure_statuses = {'error', 'failed', 'failure', 'timeout'}
        
        # Validate result presence for success status
        if self.status in success_statuses and self.result is None:
            raise ValueError("result is required for successful status")
        
        # Validate error presence for failure status
        if self.status in failure_statuses and not self.error:
            raise ValueError("error message is required for failure status")
        if self.status not in failure_statuses and self.error:
            raise ValueError("error should only be set for failure status")
        
        return self