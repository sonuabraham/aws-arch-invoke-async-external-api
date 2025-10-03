# CloudWatch Monitoring and Alerting Setup

This document describes the comprehensive CloudWatch monitoring and alerting setup for the Async External API Handler.

## Overview

The monitoring system provides comprehensive observability across all components of the async external API handler, including:

- **Lambda Functions**: Performance, errors, and custom metrics
- **Step Functions**: Execution status and duration monitoring
- **SQS Queues**: Queue depth, message age, and processing metrics
- **DynamoDB**: Performance and error monitoring
- **External APIs**: Success rates, response times, and error tracking
- **Application Metrics**: Job processing, rate limiting, and business metrics

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Lambda        │───▶│   CloudWatch     │───▶│   SNS Alerts    │
│   Functions     │    │   Metrics        │    │                 │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                              │
┌─────────────────┐           │                 ┌─────────────────┐
│   Step          │───────────┼────────────────▶│   CloudWatch    │
│   Functions     │           │                 │   Dashboard     │
└─────────────────┘           │                 └─────────────────┘
                              │
┌─────────────────┐           │                 ┌─────────────────┐
│   SQS Queues    │───────────┼────────────────▶│   CloudWatch    │
│                 │           │                 │   Alarms        │
└─────────────────┘           │                 └─────────────────┘
                              │
┌─────────────────┐           │
│   DynamoDB      │───────────┘
│                 │
└─────────────────┘
```

## Components

### 1. CloudWatch Monitoring Module (`cloudwatch_monitoring.py`)

The main monitoring construct that creates:

- **SNS Alert Topic**: Central notification hub for all alerts
- **Log Groups**: Structured logging with proper retention policies
- **CloudWatch Alarms**: Comprehensive alerting for all system components
- **CloudWatch Dashboard**: Visual monitoring interface

#### Key Features:
- Automatic alarm creation for all Lambda functions
- Step Functions execution monitoring
- SQS queue depth and age monitoring
- DynamoDB performance monitoring
- Custom application metrics tracking

### 2. Metrics Publisher (`metrics_publisher.py`)

A utility class for publishing custom metrics to CloudWatch with:

- **Batching**: Automatic batching to optimize CloudWatch API calls
- **Error Handling**: Graceful error handling with retry logic
- **Multiple Metric Types**: Support for counts, durations, percentages, and sizes
- **Convenience Methods**: Easy-to-use methods for common metric patterns

#### Usage Example:
```python
from async_external_api_handler.metrics_publisher import MetricsPublisher

# Create publisher
publisher = MetricsPublisher("AsyncExternalApiHandler")

# Add various metrics
publisher.add_count_metric("JobsProcessed", 1)
publisher.add_duration_metric("ProcessingTime", 1500.0)
publisher.add_percentage_metric("SuccessRate", 95.5)

# Publish to CloudWatch
publisher.flush_metrics()
```

## Monitoring Categories

### Lambda Function Monitoring

**Metrics Tracked:**
- Invocation count and rate
- Error count and rate
- Duration (average, max, p99)
- Throttles and concurrent executions
- Cold starts

**Alarms:**
- High error rate (>5 errors in 10 minutes)
- High duration (>10 seconds for API functions)
- Throttling events
- Memory utilization

### Step Functions Monitoring

**Metrics Tracked:**
- Execution starts, successes, failures
- Execution duration
- State transition metrics

**Alarms:**
- Execution failures (>2 failures in 10 minutes)
- Long-running executions (>23 hours)
- High failure rate

### SQS Queue Monitoring

**Metrics Tracked:**
- Queue depth (ApproximateNumberOfMessages)
- Messages in flight
- Message age
- Dead letter queue messages

**Alarms:**
- High queue depth (>1000 messages)
- Old messages (>1 hour)
- Messages in dead letter queue

### DynamoDB Monitoring

**Metrics Tracked:**
- Read/write capacity consumption
- Throttled requests
- System errors
- Item count

**Alarms:**
- Throttled requests (>5 in 10 minutes)
- High error rate (>10 errors in 10 minutes)

### External API Monitoring

**Metrics Tracked:**
- API call count and rate
- Response times
- Success/failure rates
- HTTP status codes
- Timeout events

**Alarms:**
- High failure rate (>10 failures in 10 minutes)
- High response times (>5 seconds average)
- Frequent timeouts

### Application Business Metrics

**Metrics Tracked:**
- Jobs created, completed, failed
- Processing duration by status
- Queue wait times
- Rate limiting events

**Alarms:**
- High job failure rate (>20 failures in 15 minutes)
- Excessive rate limiting (>50 events in 5 minutes)

## Dashboard Layout

The CloudWatch dashboard includes the following widgets:

### System Health Overview
- Jobs created vs completed
- Overall success rate
- System availability

### Lambda Functions
- Invocation rates
- Error rates
- Duration trends
- Throttling events

### Step Functions
- Execution status
- Duration trends
- Success/failure rates

### SQS Queues
- Queue depth over time
- Message processing rates
- Dead letter queue status

### DynamoDB
- Read/write capacity usage
- Error rates
- Performance metrics

### External APIs
- Call rates and success rates
- Response time trends
- Error breakdown by type

### Business Metrics
- Job processing pipeline
- Rate limiting activity
- Performance trends

## Alert Configuration

### Critical Alerts (Immediate Response)
- Lambda function failures
- Step Functions execution failures
- Messages in dead letter queue
- DynamoDB throttling

### Warning Alerts (Monitor Closely)
- High queue depth
- Slow response times
- Elevated error rates
- Rate limiting activity

### Informational Alerts (Trend Monitoring)
- Capacity utilization
- Performance degradation
- Usage pattern changes

## Setup and Configuration

### 1. Deploy Monitoring Stack

The monitoring is automatically deployed as part of the main CDK stack:

```python
# In async_external_api_stack.py
self.monitoring = CloudWatchMonitoring(
    self, "AsyncExternalApiMonitoring",
    lambda_functions=self.lambda_functions,
    state_machine=self.state_machine,
    sqs_queues={"main_queue": self.request_queue, "dlq": self.dlq},
    dynamodb_table=self.job_tokens_table
)
```

### 2. Configure SNS Notifications

Subscribe to the SNS alert topic to receive notifications:

```bash
aws sns subscribe \
    --topic-arn arn:aws:sns:region:account:async-external-api-alerts \
    --protocol email \
    --notification-endpoint your-email@example.com
```

### 3. Environment Variables

Configure logging and metrics in Lambda functions:

```python
# Environment variables for Lambda functions
POWERTOOLS_SERVICE_NAME = "FunctionName"
POWERTOOLS_METRICS_NAMESPACE = "AsyncExternalApiHandler"
POWERTOOLS_LOG_LEVEL = "INFO"
POWERTOOLS_LOGGER_SAMPLE_RATE = "0.1"
LOG_LEVEL = "INFO"
```

### 4. Custom Metrics Integration

Add custom metrics to your Lambda functions:

```python
from async_external_api_handler.metrics_publisher import get_metrics_publisher

def lambda_handler(event, context):
    publisher = get_metrics_publisher()
    
    try:
        # Your business logic here
        result = process_request(event)
        
        # Record success metrics
        publisher.add_count_metric("RequestsProcessed", 1)
        publisher.add_duration_metric("ProcessingTime", processing_time)
        
        return result
        
    except Exception as e:
        # Record error metrics
        publisher.add_count_metric("RequestErrors", 1)
        raise
    finally:
        # Ensure metrics are published
        publisher.flush_metrics()
```

## Best Practices

### 1. Metric Naming
- Use consistent naming conventions
- Include service/component prefixes
- Use descriptive names

### 2. Alarm Thresholds
- Set thresholds based on historical data
- Use multiple evaluation periods for stability
- Avoid alert fatigue with appropriate thresholds

### 3. Dashboard Design
- Group related metrics together
- Use appropriate time ranges
- Include both technical and business metrics

### 4. Log Retention
- Set appropriate retention periods
- Balance cost vs. debugging needs
- Use structured logging

### 5. Performance Considerations
- Batch metrics when possible
- Use sampling for high-volume metrics
- Monitor CloudWatch API usage

## Troubleshooting

### Common Issues

1. **Missing Metrics**
   - Check IAM permissions for CloudWatch
   - Verify metrics are being published
   - Check namespace and metric names

2. **False Alarms**
   - Review alarm thresholds
   - Check evaluation periods
   - Consider using composite alarms

3. **High CloudWatch Costs**
   - Review metric retention
   - Optimize dashboard queries
   - Use metric filters appropriately

### Debugging Steps

1. Check CloudWatch Logs for errors
2. Verify IAM permissions
3. Test metric publishing manually
4. Review alarm history
5. Check SNS topic subscriptions

## Cost Optimization

### Strategies
- Use appropriate log retention periods
- Optimize dashboard refresh rates
- Batch metric publishing
- Use metric filters instead of custom metrics where possible
- Monitor CloudWatch usage with billing alerts

### Estimated Costs
- CloudWatch Logs: ~$0.50/GB ingested
- CloudWatch Metrics: ~$0.30/metric/month
- CloudWatch Alarms: ~$0.10/alarm/month
- CloudWatch Dashboards: ~$3.00/dashboard/month

## Maintenance

### Regular Tasks
- Review alarm thresholds monthly
- Update dashboard layouts as needed
- Clean up unused metrics and alarms
- Monitor CloudWatch costs
- Test alert notifications

### Quarterly Reviews
- Analyze metric trends
- Optimize alarm configurations
- Review dashboard effectiveness
- Update documentation
- Assess monitoring coverage