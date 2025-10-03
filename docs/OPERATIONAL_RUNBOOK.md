# Operational Runbook

This runbook provides step-by-step procedures for operating and maintaining the Async External API Handler in production.

## Table of Contents

1. [Daily Operations](#daily-operations)
2. [Monitoring and Alerting](#monitoring-and-alerting)
3. [Incident Response](#incident-response)
4. [Maintenance Procedures](#maintenance-procedures)
5. [Backup and Recovery](#backup-and-recovery)
6. [Performance Tuning](#performance-tuning)
7. [Security Operations](#security-operations)
8. [Capacity Planning](#capacity-planning)

## Daily Operations

### Morning Health Check

**Frequency:** Daily at 9:00 AM
**Duration:** 10 minutes
**Owner:** Operations Team

#### Procedure:

1. **Run automated health check:**
```bash
python scripts/health-check.py --environment prod --output json > health-$(date +%Y%m%d).json
```

2. **Review key metrics from last 24 hours:**
```bash
# Check job submission rate
aws cloudwatch get-metric-statistics \
  --namespace AsyncExternalApiHandler \
  --metric-name JobsSubmitted \
  --start-time $(date -d '24 hours ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 3600 \
  --statistics Sum

# Check error rate
aws cloudwatch get-metric-statistics \
  --namespace AsyncExternalApiHandler \
  --metric-name JobsFailed \
  --start-time $(date -d '24 hours ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 3600 \
  --statistics Sum
```

3. **Check queue depths:**
```bash
aws sqs get-queue-attributes \
  --queue-url $(aws cloudformation describe-stacks --stack-name AsyncExternalApiStack-prod --query 'Stacks[0].Outputs[?OutputKey==`SqsQueueUrlOutput`].OutputValue' --output text) \
  --attribute-names ApproximateNumberOfMessages,ApproximateNumberOfMessagesNotVisible
```

4. **Review CloudWatch alarms:**
```bash
aws cloudwatch describe-alarms \
  --state-value ALARM \
  --alarm-name-prefix AsyncExternalApiStack-prod
```

#### Success Criteria:
- [ ] All health checks pass
- [ ] No active alarms
- [ ] Queue depth < 100 messages
- [ ] Error rate < 1%
- [ ] All Lambda functions healthy

#### Escalation:
If any criteria fail, follow [Incident Response](#incident-response) procedures.

### Weekly Capacity Review

**Frequency:** Weekly on Mondays at 10:00 AM
**Duration:** 30 minutes
**Owner:** Platform Team

#### Procedure:

1. **Review usage trends:**
```bash
# Generate weekly usage report
python scripts/generate-usage-report.py --start-date $(date -d '7 days ago' +%Y-%m-%d) --end-date $(date +%Y-%m-%d)
```

2. **Check resource utilization:**
   - Lambda concurrent executions
   - DynamoDB read/write capacity
   - SQS queue throughput
   - API Gateway request volume

3. **Review cost metrics:**
```bash
aws ce get-cost-and-usage \
  --time-period Start=$(date -d '7 days ago' +%Y-%m-%d),End=$(date +%Y-%m-%d) \
  --granularity DAILY \
  --metrics BlendedCost \
  --group-by Type=DIMENSION,Key=SERVICE
```

4. **Update capacity planning spreadsheet**

#### Action Items:
- Identify scaling needs
- Plan resource adjustments
- Update cost forecasts

## Monitoring and Alerting

### Key Metrics to Monitor

#### System Health Metrics

| Metric | Threshold | Action |
|--------|-----------|--------|
| Job Success Rate | < 95% | Investigate failures |
| API Response Time | > 5 seconds | Check performance |
| Queue Depth | > 1000 messages | Scale processing |
| Lambda Error Rate | > 2% | Review logs |
| DynamoDB Throttles | > 0 | Increase capacity |

#### Business Metrics

| Metric | Threshold | Action |
|--------|-----------|--------|
| Jobs per Hour | Trend analysis | Capacity planning |
| Average Job Duration | > 30 minutes | Optimize processing |
| External API Success Rate | < 98% | Contact external provider |
| Callback Success Rate | < 99% | Review webhook config |

### Alert Configuration

#### Critical Alerts (Immediate Response)

1. **System Down Alert**
   - Trigger: API Gateway 5xx errors > 50% for 5 minutes
   - Response: Page on-call engineer
   - SLA: 15 minutes

2. **High Error Rate Alert**
   - Trigger: Job failure rate > 10% for 10 minutes
   - Response: Notify operations team
   - SLA: 30 minutes

3. **Queue Backlog Alert**
   - Trigger: SQS queue depth > 5000 messages for 15 minutes
   - Response: Scale processing capacity
   - SLA: 1 hour

#### Warning Alerts (Business Hours Response)

1. **Performance Degradation**
   - Trigger: API latency > 10 seconds for 15 minutes
   - Response: Investigate performance
   - SLA: 4 hours

2. **Capacity Warning**
   - Trigger: Lambda concurrent executions > 80% of limit
   - Response: Plan capacity increase
   - SLA: 24 hours

### Dashboard Configuration

#### Operations Dashboard
- Real-time system health
- Current queue depths
- Active job count
- Error rates and trends

#### Business Dashboard
- Job volume trends
- Success/failure rates
- Performance metrics
- Cost tracking

## Incident Response

### Severity Levels

#### Severity 1 (Critical)
- **Definition:** Complete service outage or data loss
- **Response Time:** 15 minutes
- **Escalation:** Immediate page to on-call engineer
- **Communication:** Update status page every 30 minutes

#### Severity 2 (High)
- **Definition:** Significant performance degradation or partial outage
- **Response Time:** 1 hour
- **Escalation:** Notify operations team
- **Communication:** Update stakeholders every 2 hours

#### Severity 3 (Medium)
- **Definition:** Minor performance issues or non-critical feature impact
- **Response Time:** 4 hours
- **Escalation:** Create ticket for business hours
- **Communication:** Daily status updates

### Incident Response Procedures

#### Initial Response (First 15 minutes)

1. **Acknowledge the incident:**
```bash
# Update status page
curl -X POST https://status-api.company.com/incidents \
  -H "Authorization: Bearer $STATUS_API_TOKEN" \
  -d '{"title":"Async API Handler Issue","status":"investigating"}'
```

2. **Gather initial information:**
```bash
# Run health check
python scripts/health-check.py --environment prod --verbose

# Check recent deployments
aws cloudformation describe-stack-events \
  --stack-name AsyncExternalApiStack-prod \
  --max-items 20
```

3. **Establish communication:**
   - Create incident channel in Slack
   - Notify stakeholders
   - Assign incident commander

#### Investigation Phase (15-60 minutes)

1. **Check system components:**
```bash
# Check Lambda functions
for func in request-handler queue-processor callback-handler status-query; do
  aws lambda get-function --function-name AsyncExternalApiStack-prod-$func
done

# Check API Gateway
aws apigateway get-rest-apis --query 'items[?name==`AsyncExternalApiStack-prod`]'

# Check DynamoDB
aws dynamodb describe-table --table-name AsyncJobTokens-prod
```

2. **Review logs:**
```bash
# Check for errors in last hour
aws logs filter-log-events \
  --log-group-name /aws/lambda/AsyncExternalApiStack-prod-request-handler \
  --filter-pattern "ERROR" \
  --start-time $(date -d '1 hour ago' +%s)000
```

3. **Identify root cause:**
   - Recent deployments
   - External dependencies
   - Resource limits
   - Configuration changes

#### Resolution Phase

1. **Implement fix:**
   - Rollback deployment if needed
   - Scale resources
   - Fix configuration
   - Restart services

2. **Verify resolution:**
```bash
# Test API endpoints
curl -X POST https://api-id.execute-api.us-east-1.amazonaws.com/prod/jobs \
  -H "Content-Type: application/json" \
  -d '{"externalApiUrl":"https://httpbin.org/delay/1","payload":{},"callbackUrl":"https://httpbin.org/post"}'

# Run health check
python scripts/health-check.py --environment prod
```

3. **Monitor recovery:**
   - Watch key metrics
   - Verify normal operation
   - Clear alerts

#### Post-Incident Activities

1. **Update status page:**
```bash
curl -X PATCH https://status-api.company.com/incidents/$INCIDENT_ID \
  -H "Authorization: Bearer $STATUS_API_TOKEN" \
  -d '{"status":"resolved","message":"Service fully restored"}'
```

2. **Document incident:**
   - Timeline of events
   - Root cause analysis
   - Actions taken
   - Lessons learned

3. **Schedule post-mortem:**
   - Within 48 hours for Sev 1/2
   - Within 1 week for Sev 3
   - Include all stakeholders

## Maintenance Procedures

### Planned Maintenance

#### Monthly Security Updates

**Schedule:** First Sunday of each month, 2:00 AM UTC
**Duration:** 2 hours
**Downtime:** None (rolling updates)

1. **Pre-maintenance checklist:**
   - [ ] Notify stakeholders 48 hours in advance
   - [ ] Backup current configuration
   - [ ] Prepare rollback plan
   - [ ] Schedule maintenance window

2. **Update procedure:**
```bash
# Update dependencies
pip install --upgrade -r requirements.txt

# Run tests
pytest tests/ -v

# Deploy to staging
python deploy.py deploy --environment staging

# Validate staging deployment
python scripts/health-check.py --environment staging

# Deploy to production
python deploy.py deploy --environment prod

# Validate production deployment
python scripts/health-check.py --environment prod
```

3. **Post-maintenance verification:**
   - [ ] All health checks pass
   - [ ] No active alarms
   - [ ] Performance metrics normal
   - [ ] Update maintenance log

#### Quarterly Capacity Review

**Schedule:** Last Friday of each quarter
**Duration:** 4 hours

1. **Review growth trends:**
   - Job volume growth
   - Resource utilization trends
   - Cost analysis
   - Performance trends

2. **Update capacity plans:**
   - Scale resource limits
   - Update auto-scaling policies
   - Plan infrastructure changes
   - Budget adjustments

3. **Performance optimization:**
   - Review slow queries
   - Optimize Lambda functions
   - Update caching strategies
   - Database maintenance

### Emergency Maintenance

#### Hotfix Deployment

1. **Prepare hotfix:**
```bash
# Create hotfix branch
git checkout -b hotfix/critical-fix

# Make necessary changes
# Test changes locally

# Deploy to staging
python deploy.py deploy --environment staging

# Validate fix
python scripts/health-check.py --environment staging
```

2. **Deploy to production:**
```bash
# Deploy with approval
python deploy.py deploy --environment prod

# Monitor deployment
watch -n 30 'python scripts/health-check.py --environment prod'
```

3. **Post-deployment:**
   - Monitor for 2 hours
   - Document changes
   - Update change log

## Backup and Recovery

### Data Backup Procedures

#### DynamoDB Backup

**Frequency:** Daily at 3:00 AM UTC
**Retention:** 30 days

```bash
# Create on-demand backup
aws dynamodb create-backup \
  --table-name AsyncJobTokens-prod \
  --backup-name AsyncJobTokens-backup-$(date +%Y%m%d)

# List existing backups
aws dynamodb list-backups --table-name AsyncJobTokens-prod
```

#### Configuration Backup

**Frequency:** Before each deployment

```bash
# Backup CDK configuration
git tag deployment-$(date +%Y%m%d-%H%M%S)
git push origin --tags

# Export stack template
aws cloudformation get-template \
  --stack-name AsyncExternalApiStack-prod \
  --template-stage Processed > backup/stack-template-$(date +%Y%m%d).json
```

### Disaster Recovery Procedures

#### Complete Service Recovery

**RTO:** 4 hours
**RPO:** 24 hours

1. **Assess damage:**
   - Identify affected components
   - Determine data loss scope
   - Estimate recovery time

2. **Restore infrastructure:**
```bash
# Deploy to new region if needed
export AWS_DEFAULT_REGION=us-west-2
python deploy.py deploy --environment prod-dr

# Restore DynamoDB data
aws dynamodb restore-table-from-backup \
  --target-table-name AsyncJobTokens-prod \
  --backup-arn arn:aws:dynamodb:region:account:table/AsyncJobTokens/backup/backup-name
```

3. **Validate recovery:**
```bash
# Run comprehensive health check
python scripts/health-check.py --environment prod-dr --verbose

# Test critical workflows
python scripts/integration-test.py --environment prod-dr
```

4. **Switch traffic:**
   - Update DNS records
   - Redirect API Gateway
   - Notify clients

#### Partial Component Recovery

1. **Lambda function recovery:**
```bash
# Redeploy specific function
aws lambda update-function-code \
  --function-name AsyncExternalApiStack-prod-request-handler \
  --zip-file fileb://function.zip
```

2. **API Gateway recovery:**
```bash
# Redeploy API Gateway
aws apigateway create-deployment \
  --rest-api-id api-id \
  --stage-name prod
```

## Performance Tuning

### Lambda Optimization

#### Memory and Timeout Tuning

1. **Analyze performance metrics:**
```bash
# Get Lambda duration statistics
aws cloudwatch get-metric-statistics \
  --namespace AWS/Lambda \
  --metric-name Duration \
  --dimensions Name=FunctionName,Value=AsyncExternalApiStack-prod-queue-processor \
  --start-time $(date -d '7 days ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 3600 \
  --statistics Average,Maximum
```

2. **Optimize memory allocation:**
```bash
# Update function configuration
aws lambda update-function-configuration \
  --function-name AsyncExternalApiStack-prod-queue-processor \
  --memory-size 1024 \
  --timeout 300
```

#### Concurrency Management

1. **Monitor concurrent executions:**
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/Lambda \
  --metric-name ConcurrentExecutions \
  --dimensions Name=FunctionName,Value=AsyncExternalApiStack-prod-queue-processor \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Maximum
```

2. **Adjust reserved concurrency:**
```bash
aws lambda put-reserved-concurrency-config \
  --function-name AsyncExternalApiStack-prod-queue-processor \
  --reserved-concurrent-executions 100
```

### DynamoDB Optimization

#### Read/Write Capacity Tuning

1. **Monitor capacity utilization:**
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/DynamoDB \
  --metric-name ConsumedReadCapacityUnits \
  --dimensions Name=TableName,Value=AsyncJobTokens-prod \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Sum
```

2. **Enable auto-scaling:**
```bash
aws application-autoscaling register-scalable-target \
  --service-namespace dynamodb \
  --resource-id table/AsyncJobTokens-prod \
  --scalable-dimension dynamodb:table:ReadCapacityUnits \
  --min-capacity 5 \
  --max-capacity 1000
```

### SQS Optimization

#### Batch Size Tuning

1. **Monitor queue metrics:**
```bash
aws cloudwatch get-metric-statistics \
  --namespace AWS/SQS \
  --metric-name ApproximateNumberOfMessages \
  --dimensions Name=QueueName,Value=async-job-request-queue-prod \
  --start-time $(date -d '1 hour ago' --iso-8601) \
  --end-time $(date --iso-8601) \
  --period 300 \
  --statistics Average,Maximum
```

2. **Adjust batch size:**
```bash
aws lambda update-event-source-mapping \
  --uuid event-source-mapping-id \
  --batch-size 10 \
  --maximum-batching-window-in-seconds 5
```

## Security Operations

### Security Monitoring

#### Daily Security Checks

1. **Review CloudTrail logs:**
```bash
aws logs filter-log-events \
  --log-group-name CloudTrail/AsyncExternalApiHandler \
  --filter-pattern "{ $.errorCode = \"*UnauthorizedOperation\" || $.errorCode = \"AccessDenied*\" }" \
  --start-time $(date -d '24 hours ago' +%s)000
```

2. **Check IAM policy changes:**
```bash
aws logs filter-log-events \
  --log-group-name CloudTrail/AsyncExternalApiHandler \
  --filter-pattern "{ $.eventName = AttachRolePolicy || $.eventName = DetachRolePolicy || $.eventName = PutRolePolicy }" \
  --start-time $(date -d '24 hours ago' +%s)000
```

3. **Monitor API access patterns:**
```bash
aws logs filter-log-events \
  --log-group-name API-Gateway-Execution-Logs_api-id/prod \
  --filter-pattern "[timestamp, request_id, ip = \"suspicious.ip.address\"]" \
  --start-time $(date -d '24 hours ago' +%s)000
```

#### Weekly Security Review

1. **Review IAM permissions:**
```bash
# List all roles
aws iam list-roles --query 'Roles[?contains(RoleName, `AsyncExternalApiStack`)]'

# Check for overly permissive policies
python scripts/security-audit.py --check-iam-policies
```

2. **Update security groups:**
```bash
# Review security group rules
aws ec2 describe-security-groups \
  --filters Name=group-name,Values=AsyncExternalApiStack-* \
  --query 'SecurityGroups[*].{GroupId:GroupId,GroupName:GroupName,IpPermissions:IpPermissions}'
```

3. **Certificate management:**
```bash
# Check certificate expiration
aws acm list-certificates \
  --certificate-statuses ISSUED \
  --query 'CertificateSummaryList[?contains(DomainName, `async-api`)]'
```

### Incident Response for Security Events

#### Suspected Breach

1. **Immediate actions:**
   - Isolate affected components
   - Preserve logs and evidence
   - Notify security team
   - Document timeline

2. **Investigation:**
```bash
# Check for unusual API calls
aws logs filter-log-events \
  --log-group-name API-Gateway-Execution-Logs_api-id/prod \
  --filter-pattern "[timestamp, request_id, ip, user, method, resource, status >= 400]" \
  --start-time $(date -d '7 days ago' +%s)000
```

3. **Containment:**
   - Rotate API keys
   - Update security groups
   - Disable compromised accounts
   - Apply security patches

## Capacity Planning

### Growth Projections

#### Monthly Capacity Review

1. **Analyze usage trends:**
```bash
# Generate capacity report
python scripts/capacity-analysis.py \
  --start-date $(date -d '30 days ago' +%Y-%m-%d) \
  --end-date $(date +%Y-%m-%d) \
  --output capacity-report-$(date +%Y%m).json
```

2. **Project future needs:**
   - Job volume growth rate
   - Resource utilization trends
   - Performance requirements
   - Cost implications

3. **Update scaling policies:**
```bash
# Update auto-scaling configuration
aws application-autoscaling put-scaling-policy \
  --policy-name AsyncExternalApiHandler-scaling-policy \
  --service-namespace lambda \
  --resource-id function:AsyncExternalApiStack-prod-queue-processor \
  --scalable-dimension lambda:function:ProvisionedConcurrencyUtilization \
  --policy-type TargetTrackingScaling \
  --target-tracking-scaling-policy-configuration file://scaling-policy.json
```

### Resource Scaling

#### Proactive Scaling

1. **Monitor leading indicators:**
   - API request volume trends
   - Queue depth patterns
   - External API response times
   - Business growth metrics

2. **Scale resources before limits:**
```bash
# Increase Lambda concurrency
aws lambda put-provisioned-concurrency-config \
  --function-name AsyncExternalApiStack-prod-queue-processor \
  --provisioned-concurrency-config ProvisionedConcurrencyUnits=50

# Scale DynamoDB capacity
aws dynamodb update-table \
  --table-name AsyncJobTokens-prod \
  --provisioned-throughput ReadCapacityUnits=100,WriteCapacityUnits=100
```

#### Emergency Scaling

1. **Rapid scale-up procedure:**
```bash
# Emergency Lambda scaling
aws lambda put-reserved-concurrency-config \
  --function-name AsyncExternalApiStack-prod-queue-processor \
  --reserved-concurrent-executions 1000

# Emergency DynamoDB scaling
aws dynamodb update-table \
  --table-name AsyncJobTokens-prod \
  --provisioned-throughput ReadCapacityUnits=1000,WriteCapacityUnits=1000
```

2. **Monitor scaling impact:**
   - Watch performance metrics
   - Monitor costs
   - Verify system stability
   - Plan scale-down strategy

## Contact Information

### Escalation Matrix

| Role | Primary | Secondary | Phone | Email |
|------|---------|-----------|-------|-------|
| On-Call Engineer | John Doe | Jane Smith | +1-555-0101 | oncall@company.com |
| Operations Manager | Alice Johnson | Bob Wilson | +1-555-0102 | ops-mgr@company.com |
| Platform Architect | Carol Brown | Dave Miller | +1-555-0103 | platform@company.com |
| Security Team | Eve Davis | Frank Taylor | +1-555-0104 | security@company.com |

### External Contacts

| Service | Contact | Phone | Email | SLA |
|---------|---------|-------|-------|-----|
| AWS Support | Enterprise | +1-800-AWS-SUPPORT | aws-support@company.com | 1 hour |
| External API Provider | API Support | +1-555-0200 | api-support@provider.com | 4 hours |
| Network Provider | NOC | +1-555-0300 | noc@network.com | 2 hours |

### Communication Channels

- **Slack:** #async-api-ops
- **Email:** async-api-ops@company.com
- **Status Page:** https://status.company.com
- **Runbook Updates:** https://wiki.company.com/async-api-runbook