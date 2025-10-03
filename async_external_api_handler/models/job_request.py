"""
Job Request data model with validation
"""
from typing import Dict, Any, Optional
from pydantic import BaseModel, Field, HttpUrl, field_validator, ConfigDict
import json


class JobRequest(BaseModel):
    """
    Model for external API job requests
    """
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": "example"},
                "callback_url": "https://myapp.com/callback",
                "timeout_seconds": 3600,
                "metadata": {"user_id": "123", "priority": "high"}
            }
        }
    )

    external_api_url: HttpUrl = Field(
        ..., 
        description="URL of the external API to call"
    )
    payload: Dict[str, Any] = Field(
        ..., 
        description="Request payload to send to external API"
    )
    callback_url: HttpUrl = Field(
        ..., 
        description="URL where external service will send callback"
    )
    timeout_seconds: int = Field(
        default=86400,  # 24 hours
        ge=60,  # minimum 1 minute
        le=604800,  # maximum 7 days
        description="Timeout for the job in seconds"
    )
    metadata: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Optional metadata for the job"
    )

    @field_validator('payload')
    @classmethod
    def validate_payload_not_empty(cls, v):
        """Ensure payload is not empty"""
        if not v:
            raise ValueError("Payload cannot be empty")
        return v

    @field_validator('metadata')
    @classmethod
    def validate_metadata_size(cls, v):
        """Ensure metadata is not too large"""
        if v is not None:
            # Convert to string to estimate size
            metadata_str = json.dumps(v)
            if len(metadata_str) > 10000:  # 10KB limit
                raise ValueError("Metadata size cannot exceed 10KB")
        return v