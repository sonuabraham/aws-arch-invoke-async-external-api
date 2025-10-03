"""
CloudWatch Monitoring and Alerting Module for Async External API Handler
"""
from typing import Dict, List, Optional, Any
from aws_cdk import (
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_sns as sns,
    aws_logs as logs,
    aws_lambda as _lambda,
    aws_stepfunctions as sfn,
    aws_sqs as sqs,
    aws_dynamodb as dynamodb,
    Duration,
    RemovalPolicy
)
from constructs import Construct


class CloudWatchMonitoring(Construct):
    """
    Comprehensive CloudWatch monitoring and alerting for the Async External API Handler
    """
    
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        lambda_functions: Dict[str, _lambda.Function],
        state_machine: sfn.StateMachine,
        sqs_queues: Dict[str, sqs.Queue],
        dynamodb_table: dynamodb.Table,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        
        self.lambda_functions = lambda_functions
        self.state_machine = state_machine
        self.sqs_queues = sqs_queues
        self.dynamodb_table = dynamodb_table
        
        # Create SNS topic for alerts
        self.alert_topic = self._create_alert_topic()
        
        # Create CloudWatch log groups with proper retention
        self.log_groups = self._create_log_groups()
        
        # Create custom metrics and alarms
        self.alarms = self._create_alarms()
        
        # Create CloudWatch dashboards
        self.dashboard = self._create_dashboard()
    
    def _create_alert_topic(self) -> sns.Topic:
        """
        Create SNS topic for CloudWatch alerts
        
        Returns:
            SNS Topic for alerts
        """
        topic = sns.Topic(
            self, "AsyncApiAlertsTopic",
            topic_name="async-external-api-alerts",
            display_name="Async External API Handler Alerts"
        )
        
        return topic
    
    def _create_log_groups(self) -> Dict[str, logs.LogGroup]:
        """
        Create CloudWatch log groups for all Lambda functions with proper retention
        
        Returns:
            Dict mapping function names to log groups
        """
        log_groups = {}
        
        # Create log groups for each Lambda function
        for function_name, lambda_function in self.lambda_functions.items():
            log_group = logs.LogGroup(
                self, f"{function_name}LogGroup",
                log_group_name=f"/aws/lambda/{lambda_function.function_name}",
                retention=logs.RetentionDays.ONE_WEEK,
                removal_policy=RemovalPolicy.DESTROY
            )
            log_groups[function_name] = log_group
        
        # Create log group for Step Functions (already created in main stack, but ensure it exists)
        step_functions_log_group = logs.LogGroup(
            self, "StepFunctionsLogGroup",
            log_group_name="/aws/stepfunctions/AsyncExternalApiWorkflow",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY
        )
        log_groups["step_functions"] = step_functions_log_group
        
        return log_groups
    
    def _create_alarms(self) -> Dict[str, cloudwatch.Alarm]:
        """
        Create CloudWatch alarms for system monitoring
        
        Returns:
            Dict mapping alarm names to alarm objects
        """
        alarms = {}
        
        # Lambda function alarms
        alarms.update(self._create_lambda_alarms())
        
        # Step Functions alarms
        alarms.update(self._create_step_functions_alarms())
        
        # SQS alarms
        alarms.update(self._create_sqs_alarms())
        
        # DynamoDB alarms
        alarms.update(self._create_dynamodb_alarms())
        
        # Custom application metrics alarms
        alarms.update(self._create_application_alarms())
        
        return alarms
    
    def _create_lambda_alarms(self) -> Dict[str, cloudwatch.Alarm]:
        """
        Create alarms for Lambda functions
        
        Returns:
            Dict of Lambda-related alarms
        """
        alarms = {}
        
        for function_name, lambda_function in self.lambda_functions.items():
            # Error rate alarm
            error_alarm = cloudwatch.Alarm(
                self, f"{function_name}ErrorRateAlarm",
                alarm_name=f"async-api-{function_name}-error-rate",
                alarm_description=f"High error rate for {function_name} Lambda function",
                metric=lambda_function.metric_errors(
                    period=Duration.minutes(5),
                    statistic="Sum"
                ),
                threshold=5,
                evaluation_periods=2,
                datapoints_to_alarm=2,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
            )
            error_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
            alarms[f"{function_name}_error_rate"] = error_alarm
            
            # Duration alarm (for functions that should complete quickly)
            if function_name in ["status_query", "callback_handler"]:
                duration_alarm = cloudwatch.Alarm(
                    self, f"{function_name}DurationAlarm",
                    alarm_name=f"async-api-{function_name}-duration",
                    alarm_description=f"High duration for {function_name} Lambda function",
                    metric=lambda_function.metric_duration(
                        period=Duration.minutes(5),
                        statistic="Average"
                    ),
                    threshold=10000,  # 10 seconds
                    evaluation_periods=3,
                    comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
                    treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
                )
                duration_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
                alarms[f"{function_name}_duration"] = duration_alarm
            
            # Throttle alarm
            throttle_alarm = cloudwatch.Alarm(
                self, f"{function_name}ThrottleAlarm",
                alarm_name=f"async-api-{function_name}-throttles",
                alarm_description=f"Lambda throttles for {function_name}",
                metric=lambda_function.metric_throttles(
                    period=Duration.minutes(5),
                    statistic="Sum"
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
            )
            throttle_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
            alarms[f"{function_name}_throttles"] = throttle_alarm
        
        return alarms
    
    def _create_step_functions_alarms(self) -> Dict[str, cloudwatch.Alarm]:
        """
        Create alarms for Step Functions
        
        Returns:
            Dict of Step Functions alarms
        """
        alarms = {}
        
        # Execution failure alarm
        execution_failed_alarm = cloudwatch.Alarm(
            self, "StepFunctionsExecutionFailedAlarm",
            alarm_name="async-api-stepfunctions-execution-failed",
            alarm_description="Step Functions execution failures",
            metric=cloudwatch.Metric(
                namespace="AWS/States",
                metric_name="ExecutionsFailed",
                dimensions_map={
                    "StateMachineArn": self.state_machine.state_machine_arn
                },
                period=Duration.minutes(5),
                statistic="Sum"
            ),
            threshold=2,
            evaluation_periods=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        execution_failed_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["stepfunctions_execution_failed"] = execution_failed_alarm
        
        # Execution timeout alarm
        execution_timeout_alarm = cloudwatch.Alarm(
            self, "StepFunctionsExecutionTimeoutAlarm",
            alarm_name="async-api-stepfunctions-execution-timeout",
            alarm_description="Step Functions execution timeouts",
            metric=cloudwatch.Metric(
                namespace="AWS/States",
                metric_name="ExecutionTime",
                dimensions_map={
                    "StateMachineArn": self.state_machine.state_machine_arn
                },
                period=Duration.hours(1),
                statistic="Maximum"
            ),
            threshold=82800000,  # 23 hours in milliseconds (warn before 24h timeout)
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        execution_timeout_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["stepfunctions_execution_timeout"] = execution_timeout_alarm
        
        return alarms
    
    def _create_sqs_alarms(self) -> Dict[str, cloudwatch.Alarm]:
        """
        Create alarms for SQS queues
        
        Returns:
            Dict of SQS alarms
        """
        alarms = {}
        
        # Main queue alarms
        if "main_queue" in self.sqs_queues:
            main_queue = self.sqs_queues["main_queue"]
            
            # High queue length alarm
            high_queue_alarm = cloudwatch.Alarm(
                self, "SQSHighQueueLengthAlarm",
                alarm_name="async-api-sqs-high-queue-length",
                alarm_description="High number of messages in SQS queue",
                metric=main_queue.metric("ApproximateNumberOfMessages"),
                threshold=1000,
                evaluation_periods=2,
                datapoints_to_alarm=2,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
            )
            high_queue_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
            alarms["sqs_high_queue_length"] = high_queue_alarm
            
            # Old messages alarm
            old_messages_alarm = cloudwatch.Alarm(
                self, "SQSOldMessagesAlarm",
                alarm_name="async-api-sqs-old-messages",
                alarm_description="Old messages in SQS queue",
                metric=main_queue.metric("ApproximateAgeOfOldestMessage"),
                threshold=3600,  # 1 hour
                evaluation_periods=2,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
            )
            old_messages_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
            alarms["sqs_old_messages"] = old_messages_alarm
        
        # Dead letter queue alarms
        if "dlq" in self.sqs_queues:
            dlq = self.sqs_queues["dlq"]
            
            # Messages in DLQ alarm
            dlq_messages_alarm = cloudwatch.Alarm(
                self, "SQSDLQMessagesAlarm",
                alarm_name="async-api-sqs-dlq-messages",
                alarm_description="Messages in dead letter queue",
                metric=dlq.metric("ApproximateNumberOfMessages"),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
            )
            dlq_messages_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
            alarms["sqs_dlq_messages"] = dlq_messages_alarm
        
        return alarms
    
    def _create_dynamodb_alarms(self) -> Dict[str, cloudwatch.Alarm]:
        """
        Create alarms for DynamoDB table
        
        Returns:
            Dict of DynamoDB alarms
        """
        alarms = {}
        
        # Throttled requests alarm
        throttled_requests_alarm = cloudwatch.Alarm(
            self, "DynamoDBThrottledRequestsAlarm",
            alarm_name="async-api-dynamodb-throttled-requests",
            alarm_description="DynamoDB throttled requests",
            metric=cloudwatch.Metric(
                namespace="AWS/DynamoDB",
                metric_name="ThrottledRequests",
                dimensions_map={
                    "TableName": self.dynamodb_table.table_name
                },
                period=Duration.minutes(5),
                statistic="Sum"
            ),
            threshold=5,
            evaluation_periods=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        throttled_requests_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["dynamodb_throttled_requests"] = throttled_requests_alarm
        
        # High error rate alarm
        error_rate_alarm = cloudwatch.Alarm(
            self, "DynamoDBErrorRateAlarm",
            alarm_name="async-api-dynamodb-error-rate",
            alarm_description="High DynamoDB error rate",
            metric=cloudwatch.Metric(
                namespace="AWS/DynamoDB",
                metric_name="SystemErrors",
                dimensions_map={
                    "TableName": self.dynamodb_table.table_name
                },
                period=Duration.minutes(5),
                statistic="Sum"
            ),
            threshold=10,
            evaluation_periods=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        error_rate_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["dynamodb_error_rate"] = error_rate_alarm
        
        return alarms
    
    def _create_application_alarms(self) -> Dict[str, cloudwatch.Alarm]:
        """
        Create alarms for custom application metrics
        
        Returns:
            Dict of application-specific alarms
        """
        alarms = {}
        
        # External API failure rate alarm
        external_api_failure_alarm = cloudwatch.Alarm(
            self, "ExternalApiFailureRateAlarm",
            alarm_name="async-api-external-api-failure-rate",
            alarm_description="High external API failure rate",
            metric=cloudwatch.Metric(
                namespace="AsyncExternalApiHandler/QueueProcessor",
                metric_name="ExternalApiHttpErrors",
                period=Duration.minutes(10),
                statistic="Sum"
            ),
            threshold=10,
            evaluation_periods=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        external_api_failure_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["external_api_failure_rate"] = external_api_failure_alarm
        
        # Job failure rate alarm
        job_failure_rate_alarm = cloudwatch.Alarm(
            self, "JobFailureRateAlarm",
            alarm_name="async-api-job-failure-rate",
            alarm_description="High job failure rate",
            metric=cloudwatch.Metric(
                namespace="AsyncExternalApiHandler/QueueProcessor",
                metric_name="JobsFailed",
                period=Duration.minutes(15),
                statistic="Sum"
            ),
            threshold=20,
            evaluation_periods=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        job_failure_rate_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["job_failure_rate"] = job_failure_rate_alarm
        
        # Rate limiting alarm
        rate_limiting_alarm = cloudwatch.Alarm(
            self, "RateLimitingAlarm",
            alarm_name="async-api-rate-limiting",
            alarm_description="High rate limiting activity",
            metric=cloudwatch.Metric(
                namespace="AsyncExternalApiHandler/QueueProcessor",
                metric_name="RateLimitedRequests",
                period=Duration.minutes(5),
                statistic="Sum"
            ),
            threshold=50,
            evaluation_periods=3,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )
        rate_limiting_alarm.add_alarm_action(cw_actions.SnsAction(self.alert_topic))
        alarms["rate_limiting"] = rate_limiting_alarm
        
        return alarms
    
    def _create_dashboard(self) -> cloudwatch.Dashboard:
        """
        Create comprehensive CloudWatch dashboard
        
        Returns:
            CloudWatch Dashboard
        """
        dashboard = cloudwatch.Dashboard(
            self, "AsyncExternalApiDashboard",
            dashboard_name="AsyncExternalApiHandler-Overview"
        )
        
        # Add widgets to dashboard
        self._add_overview_widgets(dashboard)
        self._add_lambda_widgets(dashboard)
        self._add_stepfunctions_widgets(dashboard)
        self._add_sqs_widgets(dashboard)
        self._add_dynamodb_widgets(dashboard)
        self._add_application_metrics_widgets(dashboard)
        
        return dashboard
    
    def _add_overview_widgets(self, dashboard: cloudwatch.Dashboard) -> None:
        """Add overview widgets to dashboard"""
        
        # System health overview
        dashboard.add_widgets(
            cloudwatch.SingleValueWidget(
                title="System Health Overview",
                metrics=[
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler",
                        metric_name="JobsCreated",
                        statistic="Sum",
                        period=Duration.hours(1)
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="JobsCompleted",
                        statistic="Sum",
                        period=Duration.hours(1)
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="JobsFailed",
                        statistic="Sum",
                        period=Duration.hours(1)
                    )
                ],
                width=24,
                height=6
            )
        )
    
    def _add_lambda_widgets(self, dashboard: cloudwatch.Dashboard) -> None:
        """Add Lambda function widgets to dashboard"""
        
        # Lambda invocations
        lambda_metrics = []
        for function_name, lambda_function in self.lambda_functions.items():
            lambda_metrics.append(
                lambda_function.metric_invocations(
                    label=f"{function_name} Invocations"
                )
            )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Lambda Function Invocations",
                left=lambda_metrics,
                width=12,
                height=6
            )
        )
        
        # Lambda errors
        lambda_error_metrics = []
        for function_name, lambda_function in self.lambda_functions.items():
            lambda_error_metrics.append(
                lambda_function.metric_errors(
                    label=f"{function_name} Errors"
                )
            )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Lambda Function Errors",
                left=lambda_error_metrics,
                width=12,
                height=6
            )
        )
        
        # Lambda duration
        lambda_duration_metrics = []
        for function_name, lambda_function in self.lambda_functions.items():
            lambda_duration_metrics.append(
                lambda_function.metric_duration(
                    label=f"{function_name} Duration"
                )
            )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Lambda Function Duration",
                left=lambda_duration_metrics,
                width=24,
                height=6
            )
        )
    
    def _add_stepfunctions_widgets(self, dashboard: cloudwatch.Dashboard) -> None:
        """Add Step Functions widgets to dashboard"""
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Step Functions Executions",
                left=[
                    cloudwatch.Metric(
                        namespace="AWS/States",
                        metric_name="ExecutionsStarted",
                        dimensions_map={
                            "StateMachineArn": self.state_machine.state_machine_arn
                        },
                        label="Executions Started"
                    ),
                    cloudwatch.Metric(
                        namespace="AWS/States",
                        metric_name="ExecutionsSucceeded",
                        dimensions_map={
                            "StateMachineArn": self.state_machine.state_machine_arn
                        },
                        label="Executions Succeeded"
                    ),
                    cloudwatch.Metric(
                        namespace="AWS/States",
                        metric_name="ExecutionsFailed",
                        dimensions_map={
                            "StateMachineArn": self.state_machine.state_machine_arn
                        },
                        label="Executions Failed"
                    )
                ],
                width=12,
                height=6
            )
        )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Step Functions Execution Time",
                left=[
                    cloudwatch.Metric(
                        namespace="AWS/States",
                        metric_name="ExecutionTime",
                        dimensions_map={
                            "StateMachineArn": self.state_machine.state_machine_arn
                        },
                        statistic="Average",
                        label="Average Execution Time"
                    ),
                    cloudwatch.Metric(
                        namespace="AWS/States",
                        metric_name="ExecutionTime",
                        dimensions_map={
                            "StateMachineArn": self.state_machine.state_machine_arn
                        },
                        statistic="Maximum",
                        label="Max Execution Time"
                    )
                ],
                width=12,
                height=6
            )
        )
    
    def _add_sqs_widgets(self, dashboard: cloudwatch.Dashboard) -> None:
        """Add SQS widgets to dashboard"""
        
        if "main_queue" in self.sqs_queues:
            main_queue = self.sqs_queues["main_queue"]
            
            dashboard.add_widgets(
                cloudwatch.GraphWidget(
                    title="SQS Queue Metrics",
                    left=[
                        main_queue.metric("ApproximateNumberOfMessages", 
                            label="Messages Available"
                        ),
                        main_queue.metric("ApproximateNumberOfMessagesNotVisible",
                            label="Messages In Flight"
                        )
                    ],
                    width=12,
                    height=6
                )
            )
        
        if "dlq" in self.sqs_queues:
            dlq = self.sqs_queues["dlq"]
            
            dashboard.add_widgets(
                cloudwatch.GraphWidget(
                    title="Dead Letter Queue",
                    left=[
                        dlq.metric("ApproximateNumberOfMessages",
                            label="DLQ Messages"
                        )
                    ],
                    width=12,
                    height=6
                )
            )
    
    def _add_dynamodb_widgets(self, dashboard: cloudwatch.Dashboard) -> None:
        """Add DynamoDB widgets to dashboard"""
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="DynamoDB Operations",
                left=[
                    cloudwatch.Metric(
                        namespace="AWS/DynamoDB",
                        metric_name="ConsumedReadCapacityUnits",
                        dimensions_map={
                            "TableName": self.dynamodb_table.table_name
                        },
                        label="Read Capacity"
                    ),
                    cloudwatch.Metric(
                        namespace="AWS/DynamoDB",
                        metric_name="ConsumedWriteCapacityUnits",
                        dimensions_map={
                            "TableName": self.dynamodb_table.table_name
                        },
                        label="Write Capacity"
                    )
                ],
                width=12,
                height=6
            )
        )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="DynamoDB Errors",
                left=[
                    cloudwatch.Metric(
                        namespace="AWS/DynamoDB",
                        metric_name="ThrottledRequests",
                        dimensions_map={
                            "TableName": self.dynamodb_table.table_name
                        },
                        label="Throttled Requests"
                    ),
                    cloudwatch.Metric(
                        namespace="AWS/DynamoDB",
                        metric_name="SystemErrors",
                        dimensions_map={
                            "TableName": self.dynamodb_table.table_name
                        },
                        label="System Errors"
                    )
                ],
                width=12,
                height=6
            )
        )
    
    def _add_application_metrics_widgets(self, dashboard: cloudwatch.Dashboard) -> None:
        """Add application-specific metrics widgets to dashboard"""
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="External API Metrics",
                left=[
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="ExternalApiCalls",
                        label="API Calls"
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="ExternalApiHttpErrors",
                        label="API Errors"
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="ExternalApiTimeouts",
                        label="API Timeouts"
                    )
                ],
                width=12,
                height=6
            )
        )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Job Processing Metrics",
                left=[
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler",
                        metric_name="JobsCreated",
                        label="Jobs Created"
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="JobsCompleted",
                        label="Jobs Completed"
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="JobsFailed",
                        label="Jobs Failed"
                    )
                ],
                width=12,
                height=6
            )
        )
        
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Rate Limiting and Performance",
                left=[
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="RateLimitedRequests",
                        label="Rate Limited Requests"
                    ),
                    cloudwatch.Metric(
                        namespace="AsyncExternalApiHandler/QueueProcessor",
                        metric_name="ExternalApiDuration",
                        statistic="Average",
                        label="Avg API Duration"
                    )
                ],
                width=24,
                height=6
            )
        )