"""
Job Status data model with validation
"""
from typing import Dict, Any, Optional
from datetime import datetime
from enum import Enum
from pydantic import BaseModel, Field, field_validator, model_validator, ConfigDict
import uuid


class JobStatusEnum(str, Enum):
    """Enumeration of possible job statuses"""
    PENDING = "pending"
    QUEUED = "queued"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMEOUT = "timeout"


class JobStatus(BaseModel):
    """
    Model for job status tracking
    """
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "job_id": "550e8400-e29b-41d4-a716-446655440000",
                "status": "completed",
                "created_at": "2023-01-01T12:00:00Z",
                "updated_at": "2023-01-01T12:05:00Z",
                "result": {"output": "processed data"},
                "error_details": None
            }
        }
    )

    job_id: str = Field(
        ...,
        description="Unique identifier for the job"
    )
    status: JobStatusEnum = Field(
        ...,
        description="Current status of the job"
    )
    created_at: datetime = Field(
        ...,
        description="Timestamp when job was created"
    )
    updated_at: datetime = Field(
        ...,
        description="Timestamp when job was last updated"
    )
    result: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Job result data (if completed)"
    )
    error_details: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Error details (if failed)"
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

    @model_validator(mode='after')
    def validate_status_constraints(self):
        """Validate status-dependent constraints"""
        # Check updated_at is not before created_at
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot be before created_at")
        
        # Check result presence for completed status
        if self.status == JobStatusEnum.COMPLETED and self.result is None:
            raise ValueError("result is required when status is completed")
        if self.status != JobStatusEnum.COMPLETED and self.result is not None:
            raise ValueError("result should only be set when status is completed")
        
        # Check error_details presence for failed/timeout status
        failed_statuses = {JobStatusEnum.FAILED, JobStatusEnum.TIMEOUT}
        if self.status in failed_statuses and self.error_details is None:
            raise ValueError("error_details is required when status is failed or timeout")
        if self.status not in failed_statuses and self.error_details is not None:
            raise ValueError("error_details should only be set when status is failed or timeout")
        
        return self