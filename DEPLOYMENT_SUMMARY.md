# Deployment Summary

This document provides a quick reference for deploying and managing the Async External API Handler.

## Quick Deployment Commands

### Development Environment
```bash
# Deploy to dev
python deploy.py deploy --environment dev

# Validate deployment
python scripts/validate-deployment.py --environment dev

# Run health check
python scripts/health-check.py --environment dev
```

### Production Environment
```bash
# Deploy to production (with confirmation)
python deploy.py deploy --environment prod

# Deploy with auto-approval (for CI/CD)
python deploy.py deploy --environment prod --auto-approve

# Validate production deployment
python scripts/validate-deployment.py --environment prod

# Run production health check
python scripts/health-check.py --environment prod
```

## Deployment Scripts Overview

| Script | Purpose | Usage |
|--------|---------|-------|
| `deploy.py` | Main deployment script with validation | `python deploy.py deploy --environment dev` |
| `scripts/deploy.sh` | Bash deployment script with health checks | `./scripts/deploy.sh dev deploy` |
| `scripts/health-check.py` | Comprehensive system health validation | `python scripts/health-check.py --environment dev` |
| `scripts/validate-deployment.py` | Post-deployment validation | `python scripts/validate-deployment.py --environment dev` |

## Environment Configuration

The system supports three environments with different configurations:

### Development (dev)
- **Purpose**: Development and testing
- **Rate Limit**: 5 requests/second
- **Queue Size**: 500 messages
- **Timeout**: 1 hour
- **Retention**: 7 days
- **Protection**: None

### Staging (staging)
- **Purpose**: Pre-production testing
- **Rate Limit**: 10 requests/second
- **Queue Size**: 1000 messages
- **Timeout**: 12 hours
- **Retention**: 14 days
- **Protection**: Termination protection enabled

### Production (prod)
- **Purpose**: Production workloads
- **Rate Limit**: 20 requests/second
- **Queue Size**: 2000 messages
- **Timeout**: 24 hours
- **Retention**: 30 days
- **Protection**: Termination protection enabled

## Stack Outputs

After successful deployment, the following outputs are available:

```json
{
  "ApiGatewayUrlOutput": "https://abc123.execute-api.us-east-1.amazonaws.com/prod/",
  "StateMachineArnOutput": "arn:aws:states:us-east-1:123456789012:stateMachine:AsyncExternalApiWorkflow",
  "DynamodbTableNameOutput": "AsyncJobTokens",
  "SqsQueueUrlOutput": "https://sqs.us-east-1.amazonaws.com/123456789012/async-job-request-queue",
  "EnvironmentNameOutput": "dev"
}
```

## Health Check Results

The health check script validates:

- ✅ CloudFormation stack status
- ✅ Lambda function health (4 functions)
- ✅ API Gateway accessibility
- ✅ DynamoDB table status
- ✅ SQS queue accessibility
- ✅ Step Functions state machine
- ✅ CloudWatch monitoring setup

## Validation Tests

The deployment validation performs:

- **Infrastructure Tests**: All AWS resources created and configured
- **API Endpoint Tests**: REST endpoints responding correctly
- **Workflow Tests**: End-to-end job processing
- **Monitoring Tests**: CloudWatch logs and alarms configured

## Common Deployment Issues

### Issue: CDK Bootstrap Required
```bash
# Solution: Bootstrap CDK
cdk bootstrap
```

### Issue: Insufficient Permissions
```bash
# Solution: Check AWS credentials
aws sts get-caller-identity
```

### Issue: Resource Name Conflicts
```bash
# Solution: Use different environment name
python deploy.py deploy --environment dev2
```

### Issue: Stack Update Failures
```bash
# Solution: Check differences first
python deploy.py synth --environment dev
cdk diff AsyncExternalApiStack-dev
```

## Monitoring and Alerting

### Key Metrics to Monitor
- Job submission rate
- Job success/failure rates
- API Gateway latency
- SQS queue depth
- Lambda error rates
- DynamoDB throttles

### CloudWatch Dashboards
- Operations Dashboard: Real-time system health
- Business Dashboard: Job volume and performance trends

### Alerting Thresholds
- Error rate > 5%: Warning
- Queue depth > 1000: Warning
- API latency > 10s: Warning
- Lambda errors > 10/5min: Critical

## Operational Commands

### Get Stack Status
```bash
aws cloudformation describe-stacks --stack-name AsyncExternalApiStack-dev
```

### View Recent Logs
```bash
aws logs tail /aws/lambda/AsyncExternalApiStack-dev-request-handler --follow
```

### Check Queue Depth
```bash
aws sqs get-queue-attributes \
  --queue-url $(python deploy.py outputs --environment dev | grep SqsQueueUrl | cut -d: -f2-) \
  --attribute-names ApproximateNumberOfMessages
```

### Monitor Job Processing
```bash
# Watch job metrics
aws cloudwatch get-metric-statistics \
  --namespace AsyncExternalApiHandler \
  --metric-name JobsSubmitted \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Sum
```

## Rollback Procedures

### Automatic Rollback
```bash
# CDK will automatically rollback on deployment failure
# Monitor rollback progress
aws cloudformation describe-stack-events --stack-name AsyncExternalApiStack-dev
```

### Manual Rollback
```bash
# Cancel update and rollback
aws cloudformation cancel-update-stack --stack-name AsyncExternalApiStack-dev

# Continue rollback if stuck
aws cloudformation continue-update-rollback --stack-name AsyncExternalApiStack-dev
```

### Emergency Procedures
```bash
# Destroy and redeploy (development only)
python deploy.py destroy --environment dev --auto-approve
python deploy.py deploy --environment dev
```

## Documentation Links

- [Complete Deployment Guide](DEPLOYMENT.md)
- [API Reference](docs/API_REFERENCE.md)
- [Troubleshooting Guide](docs/TROUBLESHOOTING.md)
- [Operational Runbook](docs/OPERATIONAL_RUNBOOK.md)

## Support Contacts

- **Operations Team**: ops-team@company.com
- **Development Team**: dev-team@company.com
- **On-Call Engineer**: +1-555-0101

## Next Steps After Deployment

1. **Configure External API**: Update external API endpoint in configuration
2. **Set Up Monitoring**: Configure CloudWatch dashboards and alerts
3. **Test Integration**: Run integration tests with real external APIs
4. **Update Documentation**: Customize documentation for your use case
5. **Train Operations Team**: Ensure team is familiar with operational procedures