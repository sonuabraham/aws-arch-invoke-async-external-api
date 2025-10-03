# Async External API Handler - Deployment Guide

This document provides comprehensive instructions for deploying the Async External API Handler CDK stack.

## Prerequisites

### Required Software
- **Python 3.11+**: Required for Lambda runtime compatibility
- **AWS CLI**: For AWS account access and configuration
- **AWS CDK CLI**: For stack deployment (`npm install -g aws-cdk`)
- **Node.js 18+**: Required for CDK CLI

### AWS Account Setup
1. **AWS Account**: Active AWS account with appropriate permissions
2. **AWS Credentials**: Configured via AWS CLI, environment variables, or IAM roles
3. **CDK Bootstrap**: CDK toolkit must be bootstrapped in target region

### Required Permissions
The deploying user/role needs the following AWS permissions:
- CloudFormation: Full access for stack management
- IAM: Create/manage roles and policies
- Lambda: Create/manage functions and layers
- DynamoDB: Create/manage tables
- SQS: Create/manage queues
- Step Functions: Create/manage state machines
- API Gateway: Create/manage REST APIs
- CloudWatch: Create/manage logs, metrics, and alarms
- SNS: Create/manage topics (for alerting)

## Installation

### 1. Clone Repository and Install Dependencies
```bash
git clone <repository-url>
cd async-external-api-handler
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

### 2. Install CDK CLI (if not already installed)
```bash
npm install -g aws-cdk
```

### 3. Verify Installation
```bash
cdk --version
aws --version
python --version
```

## Configuration

### Environment Variables
Set the following environment variables for deployment:

```bash
# Required
export AWS_ACCOUNT_ID="123456789012"
export AWS_DEFAULT_REGION="us-east-1"

# Optional - Stack Configuration
export ENVIRONMENT_NAME="dev"                    # dev, staging, prod
export EXTERNAL_API_ENDPOINT="https://api.example.com"
export RATE_LIMIT_PER_SECOND="10"
export MAX_QUEUE_SIZE="1000"
export CALLBACK_TIMEOUT_SECONDS="86400"         # 24 hours
```

### Environment-Specific Configuration
The stack supports multiple environments with different configurations:

#### Development (dev)
- Lower resource limits
- Shorter retention periods
- No termination protection
- Destroy removal policy

#### Staging (staging)
- Production-like configuration
- Termination protection enabled
- Retain removal policy

#### Production (prod)
- High resource limits
- Long retention periods
- Termination protection enabled
- Retain removal policy

## Deployment Methods

### Method 1: Using Deployment Script (Recommended)

The deployment script provides automated deployment with validation:

```bash
# Deploy to development environment
python deploy.py deploy --environment dev

# Deploy to staging environment
python deploy.py deploy --environment staging --auto-approve

# Deploy to production environment
python deploy.py deploy --environment prod
```

#### Deployment Script Commands
```bash
# Synthesize stack (validate without deploying)
python deploy.py synth --environment dev

# Deploy new stack
python deploy.py deploy --environment dev

# Update existing stack
python deploy.py update --environment dev

# Show stack outputs
python deploy.py outputs --environment dev

# Destroy stack (use with caution)
python deploy.py destroy --environment dev --auto-approve
```

### Method 2: Using CDK CLI Directly

For more control over the deployment process:

```bash
# Bootstrap CDK (first time only)
cdk bootstrap

# Synthesize stack
ENVIRONMENT_NAME=dev cdk synth AsyncExternalApiStack-dev

# Deploy stack
ENVIRONMENT_NAME=dev cdk deploy AsyncExternalApiStack-dev

# Show differences before update
ENVIRONMENT_NAME=dev cdk diff AsyncExternalApiStack-dev

# Destroy stack
ENVIRONMENT_NAME=dev cdk destroy AsyncExternalApiStack-dev
```

### Method 3: Using CDK Context

Pass configuration via CDK context:

```bash
cdk deploy AsyncExternalApiStack-dev \
  --context environment=dev \
  --context external_api_endpoint=https://dev-api.example.com \
  --context rate_limit_per_second=5
```

## Deployment Process

### 1. Pre-Deployment Validation
The deployment script automatically validates:
- CDK CLI installation and version
- AWS credentials configuration
- Python dependencies
- Stack synthesis without errors

### 2. CDK Bootstrap (First Time Only)
```bash
# Bootstrap CDK in your AWS account/region
cdk bootstrap aws://ACCOUNT-NUMBER/REGION
```

### 3. Stack Deployment
The deployment creates the following AWS resources:

#### Core Infrastructure
- **DynamoDB Table**: Job token and status storage
- **SQS Queues**: Main queue and dead letter queue
- **Step Functions**: Workflow orchestration state machine

#### Compute Resources
- **Lambda Functions**: 4 functions for different responsibilities
  - Request Handler: Process job submissions
  - Queue Processor: Handle SQS messages and external API calls
  - Callback Handler: Process external service callbacks
  - Status Query: Handle job status queries
- **Lambda Layer**: Shared dependencies

#### API and Monitoring
- **API Gateway**: REST API with endpoints for jobs and callbacks
- **CloudWatch**: Logs, metrics, alarms, and dashboards
- **SNS Topics**: Alert notifications

#### Security
- **IAM Roles**: Least-privilege roles for each service
- **IAM Policies**: Service-specific permissions

### 4. Post-Deployment Validation
After deployment, the script validates:
- All resources created successfully
- Lambda functions configured correctly
- API Gateway endpoints accessible
- CloudWatch monitoring active

## Stack Outputs

After successful deployment, the stack provides these outputs:

```json
{
  "ApiGatewayUrlOutput": "https://abc123.execute-api.us-east-1.amazonaws.com/prod/",
  "StateMachineArnOutput": "arn:aws:states:us-east-1:123456789012:stateMachine:AsyncExternalApiWorkflow",
  "DynamodbTableNameOutput": "AsyncJobTokens",
  "SqsQueueUrlOutput": "https://sqs.us-east-1.amazonaws.com/123456789012/async-job-request-queue",
  "EnvironmentNameOutput": "dev"
}
```

## Updating the Stack

### Safe Update Process
1. **Review Changes**: Use `cdk diff` to see what will change
2. **Test in Lower Environment**: Deploy to dev/staging first
3. **Backup Data**: Ensure important data is backed up
4. **Deploy Update**: Use deployment script or CDK CLI
5. **Validate**: Run post-deployment validation tests

### Update Commands
```bash
# Show what will change
python deploy.py synth --environment prod
ENVIRONMENT_NAME=prod cdk diff AsyncExternalApiStack-prod

# Deploy update
python deploy.py update --environment prod
```

### Data Preservation
The stack is configured to preserve data during updates:
- DynamoDB tables use appropriate removal policies
- Production environments have termination protection
- Backup and restore procedures should be in place

## Monitoring and Troubleshooting

### CloudWatch Resources
After deployment, monitor these CloudWatch resources:
- **Log Groups**: `/aws/lambda/*` and `/aws/stepfunctions/*`
- **Metrics**: Custom metrics in `AsyncExternalApiHandler` namespace
- **Alarms**: Queue length, error rates, timeout alerts
- **Dashboards**: SQS and overall system metrics

### Common Issues

#### Deployment Failures
1. **Insufficient Permissions**: Ensure deploying user has required permissions
2. **Resource Limits**: Check AWS service limits in your account
3. **Name Conflicts**: Ensure stack names are unique in your account
4. **CDK Version**: Ensure CDK CLI and library versions are compatible

#### Runtime Issues
1. **Lambda Timeouts**: Check function timeout settings and external API response times
2. **Queue Backlog**: Monitor SQS queue length and processing rates
3. **API Errors**: Check API Gateway logs and Lambda function logs
4. **State Machine Failures**: Review Step Functions execution history

### Troubleshooting Commands
```bash
# Check stack status
aws cloudformation describe-stacks --stack-name AsyncExternalApiStack-dev

# View stack events
aws cloudformation describe-stack-events --stack-name AsyncExternalApiStack-dev

# Check Lambda logs
aws logs describe-log-groups --log-group-name-prefix /aws/lambda/

# View recent log events
aws logs filter-log-events --log-group-name /aws/lambda/function-name --start-time $(date -d '1 hour ago' +%s)000
```

## Security Considerations

### IAM Security
- All IAM roles follow least-privilege principle
- Cross-service permissions are explicitly granted
- No wildcard permissions in production policies

### Data Security
- DynamoDB tables encrypted at rest
- SQS queues use server-side encryption
- API Gateway uses HTTPS only
- Lambda functions use latest runtime versions

### Network Security
- API Gateway configured with appropriate CORS settings
- Lambda functions run in AWS managed VPC by default
- Consider VPC deployment for enhanced security

## Cost Optimization

### Resource Sizing
- Lambda functions sized appropriately for workload
- DynamoDB uses on-demand billing for variable workloads
- SQS queues configured with appropriate retention periods

### Monitoring Costs
- CloudWatch logs have retention policies
- Unused resources are cleaned up automatically
- Consider reserved capacity for predictable workloads

## Backup and Disaster Recovery

### Data Backup
- DynamoDB point-in-time recovery enabled
- CloudWatch logs retained per environment policy
- Consider cross-region replication for critical data

### Disaster Recovery
- Infrastructure as Code enables quick recreation
- Multi-region deployment possible with configuration changes
- Regular testing of backup and restore procedures recommended

## Support and Maintenance

### Regular Maintenance
- Monitor AWS service updates and security patches
- Update CDK and dependencies regularly
- Review and update IAM policies as needed
- Monitor costs and optimize resource usage

### Getting Help
- Check CloudWatch logs for error details
- Review AWS service health dashboard
- Use AWS Support for infrastructure issues
- Consult CDK documentation for deployment issues

## Appendix

### Environment Variable Reference
| Variable | Description | Default | Required |
|----------|-------------|---------|----------|
| `ENVIRONMENT_NAME` | Environment identifier | `dev` | No |
| `EXTERNAL_API_ENDPOINT` | Target external API URL | `https://api.example.com` | No |
| `RATE_LIMIT_PER_SECOND` | API call rate limit | `10` | No |
| `MAX_QUEUE_SIZE` | SQS queue size threshold | `1000` | No |
| `CALLBACK_TIMEOUT_SECONDS` | Callback timeout | `86400` | No |
| `AWS_DEFAULT_REGION` | AWS region | `us-east-1` | Yes |
| `CDK_DEFAULT_ACCOUNT` | AWS account ID | - | Yes |

### Resource Naming Convention
- Stack: `AsyncExternalApiStack-{environment}`
- Resources: Prefixed with logical ID and environment
- Tags: Include Project, Environment, ManagedBy, Version

### Useful CDK Commands
```bash
# List all stacks
cdk list

# Show stack template
cdk synth --json

# Compare deployed stack with local changes
cdk diff

# Show stack metadata
cdk metadata

# Doctor command for troubleshooting
cdk doctor
```