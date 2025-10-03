# Async External API Handler

AWS serverless architecture for invoking asynchronous external APIs using the service callback pattern. This system handles long-running jobs by managing request workflows, monitoring queue lengths, implementing rate limiting, and processing callbacks from external services.

## Architecture Overview

The system uses AWS Step Functions, Lambda, SQS, DynamoDB, CloudWatch, and API Gateway to create a robust, scalable solution for third-party API integration:

- **API Gateway**: REST endpoints for job submission and status queries
- **Step Functions**: Workflow orchestration with task tokens
- **Lambda Functions**: Request processing, queue handling, and callbacks
- **SQS**: Message queuing with dead letter queue support
- **DynamoDB**: Job token and status storage
- **CloudWatch**: Comprehensive monitoring and alerting

## Quick Start

### Prerequisites

- Python 3.11+
- AWS CLI configured with appropriate permissions
- AWS CDK CLI (`npm install -g aws-cdk`)
- Node.js 18+

### Installation

```bash
# Clone repository
git clone <repository-url>
cd async-external-api-handler

# Install dependencies
pip install -r requirements.txt
pip install -r requirements-dev.txt

# Install CDK CLI (if not already installed)
npm install -g aws-cdk
```

### Deployment

```bash
# Deploy to development environment
python deploy.py deploy --environment dev

# Deploy to production environment
python deploy.py deploy --environment prod --auto-approve
```

### Validation

```bash
# Run comprehensive deployment validation
python scripts/validate-deployment.py --environment dev

# Run health check
python scripts/health-check.py --environment dev
```

## Project Structure

```
async-external-api-handler/
├── app.py                              # CDK app entry point
├── deploy.py                          # Deployment script
├── cdk.json                           # CDK configuration
├── requirements.txt                   # Production dependencies
├── requirements-dev.txt               # Development dependencies
├── setup.py                          # Python package setup
├── pytest.ini                        # Pytest configuration
├── async_external_api_handler/        # Main package
│   ├── __init__.py
│   ├── async_external_api_stack.py   # Main CDK stack
│   ├── api_gateway.py                # API Gateway construct
│   ├── callback_handler.py           # Callback Lambda function
│   ├── cloudwatch_monitoring.py      # CloudWatch resources
│   ├── dynamodb_operations.py        # DynamoDB operations
│   ├── error_handling.py             # Error handling utilities
│   ├── iam_roles.py                  # IAM roles and policies
│   ├── queue_processor.py            # SQS queue processor
│   ├── request_handler.py            # Request handler Lambda
│   ├── sqs_operations.py             # SQS operations
│   ├── status_query.py               # Status query Lambda
│   └── models/                       # Data models
│       ├── __init__.py
│       ├── job_request.py           # JobRequest model
│       ├── job_status.py            # JobStatus model
│       └── external_callback.py     # ExternalCallback model
├── scripts/                          # Deployment and operational scripts
│   ├── deploy.sh                    # Bash deployment script
│   ├── health-check.py              # Health check script
│   └── validate-deployment.py       # Deployment validation
├── docs/                            # Documentation
│   ├── API_REFERENCE.md             # API documentation
│   ├── TROUBLESHOOTING.md           # Troubleshooting guide
│   └── OPERATIONAL_RUNBOOK.md       # Operations runbook
├── DEPLOYMENT.md                    # Deployment guide
└── tests/                          # Test suite
    ├── __init__.py
    ├── test_models/                # Model tests
    ├── test_integration.py         # Integration tests
    └── test_*.py                   # Component tests
```

## Usage

### Submit a Job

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

```bash
curl https://api-id.execute-api.us-east-1.amazonaws.com/prod/jobs/job-12345678-1234-1234-1234-123456789012
```

### Python SDK Example

```python
from async_api_client import AsyncApiClient

client = AsyncApiClient("https://api-id.execute-api.us-east-1.amazonaws.com/prod")

# Submit job
job = client.submit_job(
    external_api_url="https://api.example.com/process",
    payload={"document": "base64-content"},
    callback_url="https://my-service.com/callback"
)

# Wait for completion
result = client.wait_for_completion(job['jobId'])
print(f"Job completed with status: {result['status']}")
```

## Data Models

### JobRequest
- Validates external API URLs and callback URLs
- Enforces payload requirements and metadata size limits
- Configurable timeout with min/max constraints

### JobStatus
- Tracks job lifecycle with enum-based status
- Enforces status-dependent validation rules
- Maintains created/updated timestamps

### ExternalCallback
- Handles external service callback payloads
- Validates status-dependent result/error requirements
- Normalizes status values and error messages

## Testing

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=async_external_api_handler

# Run integration tests
pytest tests/test_integration.py -v

# Run specific test module
pytest tests/test_models/test_job_request.py -v
```

## Monitoring

The system includes comprehensive monitoring with:

- **CloudWatch Metrics**: Job counts, error rates, queue depths, latencies
- **CloudWatch Alarms**: Automated alerting for system issues
- **CloudWatch Logs**: Structured logging across all components
- **X-Ray Tracing**: End-to-end request tracing

### Key Metrics

- `JobsSubmitted`: Number of jobs submitted
- `JobsCompleted`: Number of jobs completed successfully
- `JobsFailed`: Number of jobs that failed
- `QueueLength`: Current SQS queue depth
- `ApiLatency`: API Gateway response times

## Operations

### Health Checks

```bash
# Comprehensive health check
python scripts/health-check.py --environment prod

# Component-specific validation
python scripts/validate-deployment.py --environment prod --component api
```

### Deployment Management

```bash
# Show deployment differences
python deploy.py synth --environment prod

# Update existing deployment
python deploy.py update --environment prod

# Get stack outputs
python deploy.py outputs --environment prod
```

### Troubleshooting

See [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) for detailed troubleshooting procedures.

## Security

The system implements security best practices:

- **IAM Roles**: Least-privilege access for all components
- **Encryption**: Data encrypted at rest and in transit
- **API Security**: Request validation and rate limiting
- **Network Security**: VPC deployment options available

## Documentation

- [API Reference](docs/API_REFERENCE.md) - Complete API documentation
- [Deployment Guide](DEPLOYMENT.md) - Detailed deployment instructions
- [Troubleshooting Guide](docs/TROUBLESHOOTING.md) - Common issues and solutions
- [Operational Runbook](docs/OPERATIONAL_RUNBOOK.md) - Operations procedures

## Development

This project uses:
- **AWS CDK** for infrastructure as code
- **Pydantic V2** for data validation
- **pytest** for testing
- **Python 3.11+** for Lambda runtime compatibility

### Contributing

1. Fork the repository
2. Create a feature branch
3. Make changes and add tests
4. Run the test suite
5. Submit a pull request

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Support

For support and questions:
- Check the [Troubleshooting Guide](docs/TROUBLESHOOTING.md)
- Review the [API Reference](docs/API_REFERENCE.md)
- Create an issue in the repository
- Contact the development team