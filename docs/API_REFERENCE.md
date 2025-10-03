# API Reference

This document provides comprehensive API reference for the Async External API Handler service.

## Base URL

The API Gateway provides a REST API with the following base URL pattern:
```
https://{api-id}.execute-api.{region}.amazonaws.com/prod/
```

The actual URL is provided as a stack output after deployment.

## Authentication

Currently, the API uses AWS IAM authentication. Future versions may support API keys or other authentication methods.

## Content Type

All requests and responses use `application/json` content type unless otherwise specified.

## Error Handling

The API returns standard HTTP status codes and error responses in the following format:

```json
{
  "error": {
    "code": "ERROR_CODE",
    "message": "Human readable error message",
    "details": {
      "field": "Additional error details"
    }
  },
  "requestId": "unique-request-identifier"
}
```

### Common Error Codes

| HTTP Status | Error Code | Description |
|-------------|------------|-------------|
| 400 | `INVALID_REQUEST` | Request validation failed |
| 404 | `JOB_NOT_FOUND` | Job ID does not exist |
| 409 | `JOB_ALREADY_EXISTS` | Job with same ID already exists |
| 429 | `RATE_LIMIT_EXCEEDED` | Too many requests |
| 500 | `INTERNAL_ERROR` | Internal server error |
| 502 | `EXTERNAL_API_ERROR` | External API call failed |
| 504 | `TIMEOUT` | Request timeout |

## Endpoints

### Submit Job

Submit a new asynchronous job for processing.

**Endpoint:** `POST /jobs`

**Request Body:**
```json
{
  "externalApiUrl": "https://api.example.com/process",
  "payload": {
    "data": "any JSON object"
  },
  "callbackUrl": "https://your-service.com/callback",
  "timeoutSeconds": 3600,
  "metadata": {
    "userId": "user123",
    "priority": "high"
  }
}
```

**Request Parameters:**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `externalApiUrl` | string | Yes | URL of the external API to call |
| `payload` | object | Yes | JSON payload to send to external API |
| `callbackUrl` | string | Yes | URL where external service will send callback |
| `timeoutSeconds` | integer | No | Timeout in seconds (default: 86400, max: 86400) |
| `metadata` | object | No | Additional metadata (max 1KB) |

**Response:**
```json
{
  "jobId": "job-12345678-1234-1234-1234-123456789012",
  "status": "PENDING",
  "createdAt": "2023-12-01T10:00:00Z",
  "estimatedCompletionTime": "2023-12-01T11:00:00Z"
}
```

**Response Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `jobId` | string | Unique job identifier |
| `status` | string | Current job status (PENDING, PROCESSING, COMPLETED, FAILED) |
| `createdAt` | string | ISO 8601 timestamp when job was created |
| `estimatedCompletionTime` | string | ISO 8601 estimated completion timestamp |

**Example:**
```bash
curl -X POST https://api-id.execute-api.us-east-1.amazonaws.com/prod/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "externalApiUrl": "https://api.example.com/process",
    "payload": {"document": "base64-encoded-content"},
    "callbackUrl": "https://my-service.com/callback"
  }'
```

### Query Job Status

Retrieve the current status and results of a job.

**Endpoint:** `GET /jobs/{jobId}`

**Path Parameters:**

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `jobId` | string | Yes | Unique job identifier |

**Response:**
```json
{
  "jobId": "job-12345678-1234-1234-1234-123456789012",
  "status": "COMPLETED",
  "createdAt": "2023-12-01T10:00:00Z",
  "updatedAt": "2023-12-01T10:30:00Z",
  "result": {
    "processedData": "result from external API"
  },
  "metadata": {
    "userId": "user123",
    "priority": "high"
  }
}
```

**Response Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `jobId` | string | Unique job identifier |
| `status` | string | Current job status |
| `createdAt` | string | ISO 8601 timestamp when job was created |
| `updatedAt` | string | ISO 8601 timestamp when job was last updated |
| `result` | object | Result data (only present when status is COMPLETED) |
| `errorDetails` | object | Error information (only present when status is FAILED) |
| `metadata` | object | Original metadata from job submission |

**Job Status Values:**

| Status | Description |
|--------|-------------|
| `PENDING` | Job submitted and waiting to be processed |
| `PROCESSING` | Job is being processed by external API |
| `COMPLETED` | Job completed successfully |
| `FAILED` | Job failed due to error |
| `TIMEOUT` | Job exceeded timeout limit |

**Example:**
```bash
curl https://api-id.execute-api.us-east-1.amazonaws.com/prod/jobs/job-12345678-1234-1234-1234-123456789012
```

### Callback Webhook

Endpoint for external services to send job completion callbacks.

**Endpoint:** `POST /callbacks`

**Request Body:**
```json
{
  "jobId": "job-12345678-1234-1234-1234-123456789012",
  "status": "completed",
  "result": {
    "processedData": "result from external service"
  }
}
```

**Request Parameters:**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `jobId` | string | Yes | Job identifier from original request |
| `status` | string | Yes | Completion status (completed, failed) |
| `result` | object | No | Result data (required if status is completed) |
| `error` | string | No | Error message (required if status is failed) |

**Response:**
```json
{
  "success": true,
  "message": "Callback processed successfully"
}
```

**Example:**
```bash
curl -X POST https://api-id.execute-api.us-east-1.amazonaws.com/prod/callbacks \
  -H "Content-Type: application/json" \
  -d '{
    "jobId": "job-12345678-1234-1234-1234-123456789012",
    "status": "completed",
    "result": {"processedDocument": "base64-result"}
  }'
```

## Rate Limiting

The API implements rate limiting to protect against abuse and ensure fair usage:

- **Job Submission**: 100 requests per minute per IP
- **Status Queries**: 1000 requests per minute per IP
- **Callbacks**: 500 requests per minute per IP

Rate limit headers are included in responses:
```
X-RateLimit-Limit: 100
X-RateLimit-Remaining: 95
X-RateLimit-Reset: 1701432000
```

## Pagination

For endpoints that return lists (future enhancement), pagination follows this pattern:

**Request Parameters:**
- `limit`: Number of items per page (default: 50, max: 100)
- `offset`: Number of items to skip
- `cursor`: Pagination cursor for efficient paging

**Response:**
```json
{
  "items": [...],
  "pagination": {
    "limit": 50,
    "offset": 0,
    "total": 150,
    "hasMore": true,
    "nextCursor": "eyJpZCI6MTIzfQ=="
  }
}
```

## Webhooks

### Callback Requirements

External services must implement callback webhooks with these requirements:

1. **HTTP Method**: POST
2. **Content-Type**: application/json
3. **Timeout**: Respond within 30 seconds
4. **Retry Policy**: Support idempotent retries
5. **Authentication**: Optional (can be configured per job)

### Callback Payload

External services should send callbacks in this format:
```json
{
  "jobId": "original-job-id",
  "status": "completed|failed",
  "result": {
    "data": "processed result"
  },
  "error": "error message if failed",
  "timestamp": "2023-12-01T10:30:00Z"
}
```

### Callback Security

For secure callbacks, external services can:
1. Use HTTPS with certificate validation
2. Include signature headers for verification
3. Use API keys or tokens for authentication

## SDK Examples

### Python SDK Example

```python
import requests
import json
import time

class AsyncApiClient:
    def __init__(self, base_url):
        self.base_url = base_url.rstrip('/')
    
    def submit_job(self, external_api_url, payload, callback_url, timeout_seconds=3600):
        """Submit a new async job"""
        url = f"{self.base_url}/jobs"
        data = {
            "externalApiUrl": external_api_url,
            "payload": payload,
            "callbackUrl": callback_url,
            "timeoutSeconds": timeout_seconds
        }
        
        response = requests.post(url, json=data)
        response.raise_for_status()
        return response.json()
    
    def get_job_status(self, job_id):
        """Get job status and results"""
        url = f"{self.base_url}/jobs/{job_id}"
        response = requests.get(url)
        response.raise_for_status()
        return response.json()
    
    def wait_for_completion(self, job_id, poll_interval=30, max_wait=3600):
        """Poll job status until completion"""
        start_time = time.time()
        
        while time.time() - start_time < max_wait:
            status = self.get_job_status(job_id)
            
            if status['status'] in ['COMPLETED', 'FAILED', 'TIMEOUT']:
                return status
            
            time.sleep(poll_interval)
        
        raise TimeoutError(f"Job {job_id} did not complete within {max_wait} seconds")

# Usage example
client = AsyncApiClient("https://api-id.execute-api.us-east-1.amazonaws.com/prod")

# Submit job
job = client.submit_job(
    external_api_url="https://api.example.com/process",
    payload={"document": "base64-content"},
    callback_url="https://my-service.com/callback"
)

print(f"Job submitted: {job['jobId']}")

# Wait for completion
result = client.wait_for_completion(job['jobId'])
print(f"Job completed with status: {result['status']}")
```

### JavaScript SDK Example

```javascript
class AsyncApiClient {
    constructor(baseUrl) {
        this.baseUrl = baseUrl.replace(/\/$/, '');
    }
    
    async submitJob(externalApiUrl, payload, callbackUrl, timeoutSeconds = 3600) {
        const response = await fetch(`${this.baseUrl}/jobs`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({
                externalApiUrl,
                payload,
                callbackUrl,
                timeoutSeconds
            })
        });
        
        if (!response.ok) {
            throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }
        
        return response.json();
    }
    
    async getJobStatus(jobId) {
        const response = await fetch(`${this.baseUrl}/jobs/${jobId}`);
        
        if (!response.ok) {
            throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }
        
        return response.json();
    }
    
    async waitForCompletion(jobId, pollInterval = 30000, maxWait = 3600000) {
        const startTime = Date.now();
        
        while (Date.now() - startTime < maxWait) {
            const status = await this.getJobStatus(jobId);
            
            if (['COMPLETED', 'FAILED', 'TIMEOUT'].includes(status.status)) {
                return status;
            }
            
            await new Promise(resolve => setTimeout(resolve, pollInterval));
        }
        
        throw new Error(`Job ${jobId} did not complete within ${maxWait}ms`);
    }
}

// Usage example
const client = new AsyncApiClient('https://api-id.execute-api.us-east-1.amazonaws.com/prod');

// Submit job
const job = await client.submitJob(
    'https://api.example.com/process',
    { document: 'base64-content' },
    'https://my-service.com/callback'
);

console.log(`Job submitted: ${job.jobId}`);

// Wait for completion
const result = await client.waitForCompletion(job.jobId);
console.log(`Job completed with status: ${result.status}`);
```

## Monitoring and Observability

### CloudWatch Metrics

The API publishes custom metrics to CloudWatch:

| Metric Name | Unit | Description |
|-------------|------|-------------|
| `JobsSubmitted` | Count | Number of jobs submitted |
| `JobsCompleted` | Count | Number of jobs completed |
| `JobsFailed` | Count | Number of jobs failed |
| `JobDuration` | Seconds | Time from submission to completion |
| `QueueLength` | Count | Current SQS queue length |
| `ApiLatency` | Milliseconds | API response time |

### Logging

All API requests are logged with structured JSON format:
```json
{
  "timestamp": "2023-12-01T10:00:00Z",
  "requestId": "req-12345",
  "method": "POST",
  "path": "/jobs",
  "statusCode": 200,
  "duration": 150,
  "userAgent": "AsyncApiClient/1.0",
  "jobId": "job-12345678-1234-1234-1234-123456789012"
}
```

### Tracing

AWS X-Ray tracing is enabled for end-to-end request tracking across all services.

## Limits and Quotas

| Resource | Limit | Description |
|----------|-------|-------------|
| Request payload size | 6 MB | Maximum size for job submission |
| Callback payload size | 6 MB | Maximum size for callback data |
| Job timeout | 24 hours | Maximum job execution time |
| Concurrent jobs | 1000 | Maximum concurrent jobs per account |
| Metadata size | 1 KB | Maximum metadata object size |
| Job retention | 30 days | How long job data is retained |

## Changelog

### Version 1.0.0 (Current)
- Initial API release
- Job submission and status query endpoints
- Callback webhook support
- Basic rate limiting
- CloudWatch integration

### Planned Features
- Batch job submission
- Job scheduling
- Enhanced authentication options
- Webhook signature verification
- Job result streaming