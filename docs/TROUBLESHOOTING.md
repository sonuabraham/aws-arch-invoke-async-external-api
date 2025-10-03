# Troubleshooting Guide

This guide helps diagnose and resolve common issues with the Async External API Handler.

## Quick Diagnostics

### Health Check Script

Run the comprehensive health check to identify issues:

```bash
# Check development environment
python scripts/health-check.py --environment dev

# Check with verbose output
python scripts/health-check.py --environment prod --verbose

# Get JSON output for automation
python scripts/health-check.py --environment staging --output json
```

### Stack Status Check

```bash
# Check stack status
aws cloudformation describe-stacks --stack-name AsyncExternalApiStack-dev

# View recent stack events
aws cloudformation describe-stack-events --stack-name AsyncExternalApiStack-dev --max-items 20
```

## Common Issues

### Deployment Issues

#### Issue: CDK Bootstrap Failed
**Symptoms:**
- Error: "This stack uses assets, so the toolkit stack must be deployed"
- Deployment fails with bootstrap-related errors

**Solution:**
```bash
# Bootstrap CDK in your account/region
cdk bootstrap

# If using specific profile
cdk bootstrap --profile your-profile

# For cross-account deployment
cdk bootstrap aws://ACCOUNT-ID/REGION
```

#### Issue: Insufficient IAM Permissions
**Symptoms:**
- AccessDenied errors during deployment
- CloudFormation stack creation fails

**Solution:**
1. Ensure deploying user has required permissions:
   - CloudFormation: Full access
   - IAM: Create/manage roles and policies
   - Lambda, DynamoDB, SQS, Step Functions, API Gateway: Full access

2. Check AWS credentials:
```bash
aws sts get-caller-identity
aws iam get-user
```

#### Issue: Resource Name Conflicts
**Symptoms:**
- "Resource already exists" errors
- Stack deployment fails on resource creation

**Solution:**
```bash
# Check for existing resources
aws cloudformation list-stacks --stack-status-filter CREATE_COMPLETE UPDATE_COMPLETE

# Use different environment name
python deploy.py deploy --environment dev2

# Clean up failed stack
aws cloudformation delete-stack --stack-name AsyncExternalApiStack-dev
```

#### Issue: CDK Version Mismatch
**Symptoms:**
- Synthesis errors
- "Unsupported feature" errors

**Solution:**
```bash
# Check CDK versions
cdk --version
python -c "import aws_cdk; print(aws_cdk.__version__)"

# Update CDK CLI
npm update -g aws-cdk

# Update Python CDK library
pip install --upgrade aws-cdk-lib
```

### Runtime Issues

#### Issue: Lambda Function Timeouts
**Symptoms:**
- Jobs stuck in PROCESSING state
- Lambda timeout errors in CloudWatch logs

**Diagnosis:**
```bash
# Check Lambda function logs
aws logs filter-log-events \
  --log-group-name /aws/lambda/AsyncExternalApiStack-dev-queue-processor \
  --start-time $(date -d '1 hour ago' +%s)000

# Check function configuration
aws lambda get-function --function-name AsyncExternalApiStack-dev-queue-processor
```

**Solution:**
1. Increase Lambda timeout in CDK stack
2. Optimize external API call timeout
3. Implement proper retry logic

#### Issue: SQS Queue Backlog
**Symptoms:**
- High queue length metrics
- Jobs not being processed
- Delayed job execution

**Diagnosis:**
```bash
# Check queue attributes
aws sqs get-queue-attributes \
  --queue-url https://sqs.region.amazonaws.com/account/queue-name \
  --attribute-names All

# Check dead letter queue
aws sqs get-queue-attributes \
  --queue-url https://sqs.region.amazonaws.com/account/dlq-name \
  --attribute-names All
```

**Solution:**
1. Increase Lambda concurrency
2. Optimize queue processor performance
3. Check external API rate limits
4. Scale queue processing

#### Issue: DynamoDB Throttling
**Symptoms:**
- ProvisionedThroughputExceededException errors
- Slow job status updates
- High DynamoDB error rates

**Diagnosis:**
```bash
# Check DynamoDB metrics
aws cloudwatch get-metric-statistics \
  --namespace AWS/DynamoDB \
  --metric-name ConsumedReadCapacityUnits \
  --dimensions Name=TableName,Value=AsyncJobTokens \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Sum
```

**Solution:**
1. Enable DynamoDB auto-scaling
2. Switch to on-demand billing mode
3. Optimize query patterns
4. Implement exponential backoff

#### Issue: Step Functions Execution Failures
**Symptoms:**
- Workflows failing unexpectedly
- Jobs stuck in intermediate states
- Step Functions error notifications

**Diagnosis:**
```bash
# List recent executions
aws stepfunctions list-executions \
  --state-machine-arn arn:aws:states:region:account:stateMachine:AsyncExternalApiWorkflow \
  --status-filter FAILED

# Get execution details
aws stepfunctions describe-execution \
  --execution-arn arn:aws:states:region:account:execution:AsyncExternalApiWorkflow:execution-name
```

**Solution:**
1. Check Lambda function permissions
2. Validate state machine definition
3. Review error handling logic
4. Check task token management

### API Gateway Issues

#### Issue: API Gateway 502/504 Errors
**Symptoms:**
- Bad Gateway or Gateway Timeout errors
- API requests failing intermittently

**Diagnosis:**
```bash
# Check API Gateway logs
aws logs filter-log-events \
  --log-group-name API-Gateway-Execution-Logs_api-id/prod \
  --start-time $(date -d '1 hour ago' +%s)000

# Test API endpoint directly
curl -v https://api-id.execute-api.region.amazonaws.com/prod/jobs
```

**Solution:**
1. Check Lambda function health
2. Verify API Gateway integration configuration
3. Review Lambda function timeout settings
4. Check IAM permissions for API Gateway

#### Issue: CORS Errors
**Symptoms:**
- Browser requests blocked by CORS policy
- Preflight request failures

**Solution:**
1. Verify CORS configuration in CDK stack
2. Check allowed origins, methods, and headers
3. Test with curl to isolate browser issues

### External API Integration Issues

#### Issue: External API Timeouts
**Symptoms:**
- Jobs failing with timeout errors
- External API calls not completing

**Diagnosis:**
```bash
# Check queue processor logs for external API calls
aws logs filter-log-events \
  --log-group-name /aws/lambda/AsyncExternalApiStack-dev-queue-processor \
  --filter-pattern "external_api" \
  --start-time $(date -d '1 hour ago' +%s)000
```

**Solution:**
1. Increase external API timeout settings
2. Implement retry logic with exponential backoff
3. Check external API service status
4. Validate network connectivity

#### Issue: Callback Webhook Not Received
**Symptoms:**
- Jobs stuck in PROCESSING state
- No callback received from external service

**Diagnosis:**
```bash
# Check callback handler logs
aws logs filter-log-events \
  --log-group-name /aws/lambda/AsyncExternalApiStack-dev-callback-handler \
  --start-time $(date -d '1 hour ago' +%s)000

# Verify webhook URL accessibility
curl -X POST https://api-id.execute-api.region.amazonaws.com/prod/callbacks \
  -H "Content-Type: application/json" \
  -d '{"jobId":"test","status":"completed","result":{}}'
```

**Solution:**
1. Verify callback URL is accessible from external service
2. Check API Gateway logs for callback requests
3. Validate callback payload format
4. Implement callback retry mechanism

### Monitoring and Alerting Issues

#### Issue: Missing CloudWatch Metrics
**Symptoms:**
- No custom metrics appearing in CloudWatch
- Monitoring dashboards empty

**Diagnosis:**
```bash
# List available metrics
aws cloudwatch list-metrics --namespace AsyncExternalApiHandler

# Check metric publishing code in Lambda functions
aws logs filter-log-events \
  --log-group-name /aws/lambda/function-name \
  --filter-pattern "metric"
```

**Solution:**
1. Verify CloudWatch permissions for Lambda functions
2. Check metric publishing code
3. Validate metric namespace and dimensions
4. Review CloudWatch agent configuration

#### Issue: Alarms Not Triggering
**Symptoms:**
- No alert notifications despite issues
- Alarms in INSUFFICIENT_DATA state

**Diagnosis:**
```bash
# Check alarm configuration
aws cloudwatch describe-alarms --alarm-names alarm-name

# Check alarm history
aws cloudwatch describe-alarm-history --alarm-name alarm-name
```

**Solution:**
1. Verify alarm thresholds and evaluation periods
2. Check SNS topic configuration
3. Validate metric data availability
4. Review alarm actions

## Performance Troubleshooting

### High Latency Issues

#### Diagnosis Steps:
1. **Check API Gateway latency:**
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/ApiGateway \
  --metric-name Latency \
  --dimensions Name=ApiName,Value=AsyncExternalApiStack-dev \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Average,Maximum
```

2. **Check Lambda duration:**
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/Lambda \
  --metric-name Duration \
  --dimensions Name=FunctionName,Value=AsyncExternalApiStack-dev-request-handler \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Average,Maximum
```

3. **Check DynamoDB latency:**
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/DynamoDB \
  --metric-name SuccessfulRequestLatency \
  --dimensions Name=TableName,Value=AsyncJobTokens Name=Operation,Value=GetItem \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Average,Maximum
```

#### Optimization Solutions:
1. **Lambda optimization:**
   - Increase memory allocation
   - Use provisioned concurrency
   - Optimize cold start performance

2. **DynamoDB optimization:**
   - Use consistent reads only when necessary
   - Optimize partition key design
   - Enable DynamoDB Accelerator (DAX)

3. **API Gateway optimization:**
   - Enable caching
   - Use regional endpoints
   - Optimize request/response mapping

### Memory Issues

#### Lambda Memory Errors:
```bash
# Check Lambda memory usage
aws logs filter-log-events \
  --log-group-name /aws/lambda/function-name \
  --filter-pattern "Memory Size" \
  --start-time $(date -d '1 hour ago' +%s)000
```

**Solution:**
1. Increase Lambda memory allocation
2. Optimize memory usage in code
3. Use streaming for large payloads

### Concurrency Issues

#### Lambda Throttling:
```bash
# Check Lambda throttles
aws cloudwatch get-metric-statistics \
  --namespace AWS/Lambda \
  --metric-name Throttles \
  --dimensions Name=FunctionName,Value=function-name \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Sum
```

**Solution:**
1. Increase Lambda reserved concurrency
2. Implement exponential backoff
3. Use SQS for buffering

## Security Troubleshooting

### IAM Permission Issues

#### Diagnosis:
```bash
# Check IAM role policies
aws iam list-attached-role-policies --role-name role-name
aws iam get-role-policy --role-name role-name --policy-name policy-name

# Check CloudTrail for access denied events
aws logs filter-log-events \
  --log-group-name CloudTrail/CloudWatchLogGroup \
  --filter-pattern "AccessDenied"
```

#### Solution:
1. Review and update IAM policies
2. Use AWS IAM Policy Simulator
3. Enable CloudTrail for detailed logging

### Network Security Issues

#### VPC Configuration:
```bash
# Check VPC endpoints
aws ec2 describe-vpc-endpoints

# Check security groups
aws ec2 describe-security-groups --group-ids sg-id
```

## Log Analysis

### Useful Log Queries

#### Find all errors in the last hour:
```bash
aws logs filter-log-events \
  --log-group-name /aws/lambda/function-name \
  --filter-pattern "ERROR" \
  --start-time $(date -d '1 hour ago' +%s)000
```

#### Find specific job processing:
```bash
aws logs filter-log-events \
  --log-group-name /aws/lambda/function-name \
  --filter-pattern "job-12345678-1234-1234-1234-123456789012" \
  --start-time $(date -d '1 day ago' +%s)000
```

#### Find timeout issues:
```bash
aws logs filter-log-events \
  --log-group-name /aws/lambda/function-name \
  --filter-pattern "Task timed out" \
  --start-time $(date -d '1 hour ago' +%s)000
```

## Recovery Procedures

### Stuck Job Recovery

1. **Identify stuck jobs:**
```bash
# Query DynamoDB for old PROCESSING jobs
aws dynamodb scan \
  --table-name AsyncJobTokens \
  --filter-expression "#status = :status AND #created < :threshold" \
  --expression-attribute-names '{"#status":"status","#created":"createdAt"}' \
  --expression-attribute-values '{":status":{"S":"PROCESSING"},":threshold":{"N":"'$(date -d '1 hour ago' +%s)'"}}'
```

2. **Manual job completion:**
```bash
# Update job status manually
aws dynamodb update-item \
  --table-name AsyncJobTokens \
  --key '{"jobId":{"S":"job-id"}}' \
  --update-expression "SET #status = :status, #updated = :updated" \
  --expression-attribute-names '{"#status":"status","#updated":"updatedAt"}' \
  --expression-attribute-values '{":status":{"S":"FAILED"},":updated":{"N":"'$(date +%s)'"}}'
```

### Queue Purging

```bash
# Purge SQS queue
aws sqs purge-queue --queue-url https://sqs.region.amazonaws.com/account/queue-name

# Purge dead letter queue
aws sqs purge-queue --queue-url https://sqs.region.amazonaws.com/account/dlq-name
```

### Emergency Stack Rollback

```bash
# Rollback to previous stack version
aws cloudformation cancel-update-stack --stack-name AsyncExternalApiStack-dev

# Or continue rollback if stuck
aws cloudformation continue-update-rollback --stack-name AsyncExternalApiStack-dev
```

## Getting Help

### AWS Support Resources

1. **AWS Support Center**: For infrastructure issues
2. **AWS Forums**: Community support
3. **AWS Documentation**: Service-specific guidance
4. **AWS Status Page**: Service health information

### Internal Escalation

1. **Check monitoring dashboards**
2. **Review recent deployments**
3. **Gather relevant logs and metrics**
4. **Document reproduction steps**
5. **Escalate to development team**

### Useful Commands Reference

```bash
# Quick stack status
aws cloudformation describe-stacks --stack-name AsyncExternalApiStack-dev --query 'Stacks[0].StackStatus'

# Get stack outputs
aws cloudformation describe-stacks --stack-name AsyncExternalApiStack-dev --query 'Stacks[0].Outputs'

# Check Lambda function status
aws lambda get-function --function-name function-name --query 'Configuration.State'

# Get recent CloudWatch logs
aws logs tail /aws/lambda/function-name --follow

# Check SQS queue depth
aws sqs get-queue-attributes --queue-url queue-url --attribute-names ApproximateNumberOfMessages

# List Step Functions executions
aws stepfunctions list-executions --state-machine-arn state-machine-arn --status-filter RUNNING
```