# Design Document

## Overview

This design implements a serverless asynchronous external API handler using AWS services. The architecture follows the service callback pattern to manage long-running external API requests through a Step Functions workflow, with proper monitoring, rate limiting, and callback handling capabilities.

## Architecture

The system consists of the following main components:

```mermaid
graph TB
    Client[Client Application] --> API[API Gateway]
    API --> SF[Step Functions Workflow]
    SF --> Lambda1[Request Handler Lambda]
    SF --> Lambda2[Callback Handler Lambda]
    SF --> Lambda3[Processor Lambda]
    
    Lambda1 --> SQS[Amazon SQS Queue]
    Lambda1 --> DDB[DynamoDB Token Store]
    
    SQS --> Lambda4[Queue Processor Lambda]
    Lambda4 --> ExtAPI[External Third-Party API]
    
    ExtAPI --> Webhook[API Gateway Webhook]
    Webhook --> Lambda2
    Lambda2 --> DDB
    Lambda2 --> SF
    
    CW[CloudWatch] --> Lambda4
    Lambda4 --> CW
    
    SF --> Lambda3
    Lambda3 --> Client
```

### Core Workflow

1. **Request Initiation**: Client submits request to API Gateway
2. **Workflow Creation**: Step Functions creates workflow with task token
3. **Token Storage**: Task token and payload stored in DynamoDB
4. **Queue Processing**: Request queued in SQS for rate-limited processing
5. **External API Call**: Lambda processes queue and calls external API
6. **Callback Handling**: External service sends callback to webhook
7. **Workflow Completion**: Callback handler resumes Step Functions workflow
8. **Result Processing**: Final processor returns results to client

## Components and Interfaces

### 1. API Gateway

**Purpose**: Provides REST endpoints for request submission and status queries

**Endpoints**:
- `POST /jobs` - Submit new async job
- `GET /jobs/{jobId}` - Query job status
- `POST /callbacks` - Webhook endpoint for external service callbacks

**Integration**: Direct integration with Step Functions for job submission, Lambda for status queries and callbacks

### 2. Step Functions State Machine

**Purpose**: Orchestrates the async workflow with proper error handling and timeouts

**States**:
- **Start**: Initialize workflow and generate task token
- **Store Token**: Save task token and request data to DynamoDB
- **Queue Request**: Send request to SQS queue
- **Wait for Callback**: Pause workflow until external callback received
- **Process Result**: Handle successful callback and return results
- **Handle Timeout**: Manage workflow timeouts and failures

**Configuration**:
- Timeout: 24 hours (configurable)
- Retry policy: Exponential backoff for transient failures
- Error handling: Dead letter queue for failed workflows

### 3. Lambda Functions

#### Request Handler Lambda
- **Runtime**: Python 3.11
- **Purpose**: Process incoming requests and store workflow tokens
- **Environment Variables**: DynamoDB table name, SQS queue URL
- **IAM Permissions**: DynamoDB write, SQS send message

#### Queue Processor Lambda
- **Runtime**: Python 3.11
- **Purpose**: Process SQS messages and call external APIs with rate limiting
- **Triggers**: SQS queue (batch size: 1-10, configurable)
- **Environment Variables**: External API endpoint, rate limit settings
- **IAM Permissions**: SQS receive/delete, CloudWatch metrics, DynamoDB read

#### Callback Handler Lambda
- **Runtime**: Python 3.11
- **Purpose**: Process external service callbacks and resume workflows
- **Triggers**: API Gateway webhook
- **Environment Variables**: DynamoDB table name
- **IAM Permissions**: DynamoDB read/write, Step Functions send task success/failure

#### Status Query Lambda
- **Runtime**: Python 3.11
- **Purpose**: Handle job status queries
- **Triggers**: API Gateway GET requests
- **Environment Variables**: DynamoDB table name
- **IAM Permissions**: DynamoDB read

### 4. Amazon SQS

**Configuration**:
- **Queue Type**: Standard queue
- **Visibility Timeout**: 300 seconds
- **Message Retention**: 14 days
- **Dead Letter Queue**: Enabled with max receive count of 3
- **Redrive Policy**: Send failed messages to DLQ after 3 attempts

### 5. DynamoDB

**Table Schema**:
```json
{
  "TableName": "AsyncJobTokens",
  "KeySchema": [
    {
      "AttributeName": "jobId",
      "KeyType": "HASH"
    }
  ],
  "AttributeDefinitions": [
    {
      "AttributeName": "jobId",
      "AttributeType": "S"
    }
  ],
  "BillingMode": "PAY_PER_REQUEST"
}
```

**Item Structure**:
```json
{
  "jobId": "string",
  "taskToken": "string",
  "requestPayload": "object",
  "status": "string",
  "createdAt": "timestamp",
  "updatedAt": "timestamp",
  "result": "object",
  "errorDetails": "object"
}
```

### 6. CloudWatch Integration

**Metrics**:
- Queue length monitoring
- Lambda execution metrics
- API Gateway request metrics
- Step Functions execution metrics

**Alarms**:
- High queue length (> 1000 messages)
- Lambda error rate (> 5%)
- Step Functions failure rate (> 2%)

## Data Models

### Job Request Model
```python
@dataclass
class JobRequest:
    external_api_url: str
    payload: Dict[str, Any]
    callback_url: str
    timeout_seconds: int = 86400  # 24 hours
    metadata: Optional[Dict[str, Any]] = None
```

### Job Status Model
```python
@dataclass
class JobStatus:
    job_id: str
    status: JobStatusEnum
    created_at: datetime
    updated_at: datetime
    result: Optional[Dict[str, Any]] = None
    error_details: Optional[Dict[str, Any]] = None
```

### Callback Model
```python
@dataclass
class ExternalCallback:
    job_id: str
    status: str
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
```

## Error Handling

### Timeout Management
- Step Functions workflow timeout: 24 hours
- Lambda function timeout: 15 minutes
- SQS visibility timeout: 5 minutes
- External API call timeout: 30 seconds

### Retry Strategies
- **Transient Failures**: Exponential backoff with jitter
- **Rate Limiting**: Adaptive delay based on queue metrics
- **Network Errors**: 3 retries with increasing delays
- **Permanent Failures**: Immediate failure with error logging

### Dead Letter Queues
- SQS DLQ for failed message processing
- Step Functions error handling for workflow failures
- CloudWatch alarms for monitoring failure rates

## Testing Strategy

### Unit Tests
- Lambda function logic testing
- Data model validation
- Error handling scenarios
- Rate limiting algorithms

### Integration Tests
- End-to-end workflow testing
- API Gateway endpoint validation
- DynamoDB operations
- SQS message processing

### Load Tests
- Concurrent request handling
- Queue processing under load
- Rate limiting effectiveness
- System scalability limits

### Mock External Services
- Simulated external API responses
- Callback webhook testing
- Timeout scenario testing
- Error response handling

## Security Considerations

### IAM Roles and Policies
- Principle of least privilege
- Service-specific roles
- Cross-service permissions
- Resource-based policies

### API Security
- API Gateway authentication
- Request validation
- Rate limiting at API level
- CORS configuration

### Data Protection
- Encryption at rest (DynamoDB)
- Encryption in transit (HTTPS)
- Sensitive data handling
- Audit logging

## Deployment Configuration

### CDK Stack Structure
```
AsyncExternalApiStack/
├── api_gateway.py
├── step_functions.py
├── lambda_functions.py
├── sqs_queues.py
├── dynamodb_tables.py
├── cloudwatch_monitoring.py
└── iam_roles.py
```

### Environment Variables
- `EXTERNAL_API_ENDPOINT`: Target external API URL
- `RATE_LIMIT_PER_SECOND`: Maximum requests per second
- `MAX_QUEUE_SIZE`: Queue size threshold for scaling
- `CALLBACK_TIMEOUT_SECONDS`: Maximum callback wait time

### Monitoring and Alerting
- CloudWatch dashboards for system metrics
- SNS notifications for critical alerts
- X-Ray tracing for request flow analysis
- Cost monitoring and optimization alerts