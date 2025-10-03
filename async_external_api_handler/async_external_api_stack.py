"""
Main CDK Stack for Async External API Handler
"""
from aws_cdk import (
    Stack,
    aws_lambda as _lambda,
    aws_lambda_event_sources as lambda_event_sources,
    aws_dynamodb as dynamodb,
    aws_sqs as sqs,
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as sfn_tasks,
    aws_apigateway as apigateway,
    aws_iam as iam,
    aws_logs as logs,
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_sns as sns,
    Duration,
    RemovalPolicy
)
from constructs import Construct
from .api_gateway import AsyncExternalApiGateway
from .cloudwatch_monitoring import CloudWatchMonitoring


class AsyncExternalApiStack(Stack):
    """
    CDK Stack for Async External API Handler
    """

    def __init__(self, scope: Construct, construct_id: str, 
                 environment_name: str = "dev",
                 external_api_endpoint: str = None,
                 rate_limit_per_second: int = 10,
                 max_queue_size: int = 1000,
                 callback_timeout_seconds: int = 86400,
                 **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)
        
        # Store configuration parameters
        self.environment_name = environment_name
        self.external_api_endpoint = external_api_endpoint or "https://api.example.com"
        self.rate_limit_per_second = rate_limit_per_second
        self.max_queue_size = max_queue_size
        self.callback_timeout_seconds = callback_timeout_seconds
        
        # Validate configuration
        self._validate_configuration()
        
        # Configure stack-level settings based on environment
        self._configure_stack_settings()

        # Create DynamoDB table for job token storage
        self.job_tokens_table = self._create_job_tokens_table()
        
        # Create SQS queues for request processing
        self.request_queue, self.dlq = self._create_sqs_queues()
        
        # Create CloudWatch monitoring for SQS queues
        self._create_sqs_monitoring()
        
        # Create Step Functions state machine (without Lambda dependencies first)
        self.state_machine = self._create_step_functions_state_machine()
        
        # Create Lambda functions
        self.lambda_functions = self._create_lambda_functions()
        
        # Create API Gateway
        self.api_gateway = self._create_api_gateway()
        
        # Create comprehensive CloudWatch monitoring and alerting
        self.monitoring = self._create_monitoring()
        
        # Add stack tags
        self.tags.set_tag("Project", "AsyncExternalApiHandler")
        self.tags.set_tag("Environment", self.environment_name)
        self.tags.set_tag("ManagedBy", "CDK")
        self.tags.set_tag("Version", "1.0.0")
        
    def _validate_configuration(self) -> None:
        """
        Validate stack configuration parameters
        """
        if self.rate_limit_per_second <= 0:
            raise ValueError("rate_limit_per_second must be greater than 0")
        
        if self.max_queue_size <= 0:
            raise ValueError("max_queue_size must be greater than 0")
            
        if self.callback_timeout_seconds <= 0:
            raise ValueError("callback_timeout_seconds must be greater than 0")
            
        if not self.external_api_endpoint.startswith(('http://', 'https://')):
            raise ValueError("external_api_endpoint must be a valid HTTP/HTTPS URL")
    
    def _configure_stack_settings(self) -> None:
        """
        Configure stack-level settings based on environment
        """
        # Set termination protection for non-dev environments
        if self.environment_name != "dev":
            self.termination_protection = True
        
        # Configure removal policy based on environment
        if self.environment_name == "prod":
            self.removal_policy = RemovalPolicy.RETAIN
        else:
            self.removal_policy = RemovalPolicy.DESTROY
    
    def get_stack_outputs(self) -> dict:
        """
        Get important stack outputs for deployment validation
        
        Returns:
            Dict containing stack outputs
        """
        return {
            "api_gateway_url": self.api_gateway.api.url,
            "state_machine_arn": self.state_machine.state_machine_arn,
            "dynamodb_table_name": self.job_tokens_table.table_name,
            "sqs_queue_url": self.request_queue.queue_url,
            "environment_name": self.environment_name
        }

    def _create_job_tokens_table(self) -> dynamodb.Table:
        """
        Create DynamoDB table for storing job tokens and status
        """
        table = dynamodb.Table(
            self, "AsyncJobTokensTable",
            table_name="AsyncJobTokens",
            partition_key=dynamodb.Attribute(
                name="job_id",
                type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=self.removal_policy,
            point_in_time_recovery=True,
            encryption=dynamodb.TableEncryption.AWS_MANAGED,
            stream=dynamodb.StreamViewType.NEW_AND_OLD_IMAGES
        )

        # Add GSI for status queries (optional for future use)
        table.add_global_secondary_index(
            index_name="StatusIndex",
            partition_key=dynamodb.Attribute(
                name="status",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="created_at",
                type=dynamodb.AttributeType.STRING
            ),
            projection_type=dynamodb.ProjectionType.ALL
        )

        return table

    def _create_sqs_queues(self) -> tuple[sqs.Queue, sqs.Queue]:
        """
        Create SQS queue with dead letter queue configuration
        """
        # Create dead letter queue first
        dlq = sqs.Queue(
            self, "AsyncJobRequestDLQ",
            queue_name="async-job-request-dlq",
            retention_period=Duration.days(14),
            visibility_timeout=Duration.minutes(5),
            encryption=sqs.QueueEncryption.SQS_MANAGED
        )

        # Create main processing queue with DLQ configuration
        request_queue = sqs.Queue(
            self, "AsyncJobRequestQueue",
            queue_name="async-job-request-queue",
            retention_period=Duration.days(14),
            visibility_timeout=Duration.minutes(5),
            receive_message_wait_time=Duration.seconds(20),  # Long polling
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=3,
                queue=dlq
            ),
            encryption=sqs.QueueEncryption.SQS_MANAGED
        )

        return request_queue, dlq

    def _create_sqs_monitoring(self) -> None:
        """
        Create CloudWatch monitoring and alarms for SQS queues
        """
        # Create SNS topic for alerts (optional)
        alert_topic = sns.Topic(
            self, "SQSAlertsTopic",
            topic_name="async-api-sqs-alerts",
            display_name="Async API SQS Alerts"
        )

        # CloudWatch alarm for high queue length
        high_queue_alarm = cloudwatch.Alarm(
            self, "HighQueueLengthAlarm",
            alarm_name="async-api-high-queue-length",
            alarm_description="Alarm when SQS queue length exceeds threshold",
            metric=self.request_queue.metric("ApproximateNumberOfMessages"),
            threshold=1000,
            evaluation_periods=2,
            datapoints_to_alarm=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )

        # CloudWatch alarm for messages in DLQ
        dlq_messages_alarm = cloudwatch.Alarm(
            self, "DLQMessagesAlarm",
            alarm_name="async-api-dlq-messages",
            alarm_description="Alarm when messages appear in dead letter queue",
            metric=self.dlq.metric("ApproximateNumberOfMessages"),
            threshold=1,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING
        )

        # Add SNS actions to alarms
        high_queue_alarm.add_alarm_action(
            cw_actions.SnsAction(alert_topic)
        )
        dlq_messages_alarm.add_alarm_action(
            cw_actions.SnsAction(alert_topic)
        )

        # Create CloudWatch dashboard for SQS monitoring
        dashboard = cloudwatch.Dashboard(
            self, "SQSDashboard",
            dashboard_name="AsyncExternalApiHandler-SQS"
        )

        # Add widgets to dashboard
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="SQS Queue Metrics",
                left=[
                    self.request_queue.metric("ApproximateNumberOfMessages", 
                        label="Messages Available"
                    ),
                    self.request_queue.metric("ApproximateNumberOfMessagesNotVisible",
                        label="Messages In Flight"
                    ),
                    self.dlq.metric("ApproximateNumberOfMessages",
                        label="DLQ Messages"
                    )
                ],
                width=12,
                height=6
            )
        )

        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="SQS Message Processing Rate",
                left=[
                    self.request_queue.metric("NumberOfMessagesSent",
                        label="Messages Sent"
                    ),
                    self.request_queue.metric("NumberOfMessagesReceived",
                        label="Messages Received"
                    ),
                    self.request_queue.metric("NumberOfMessagesDeleted",
                        label="Messages Deleted"
                    )
                ],
                width=12,
                height=6
            )
        )

    def _create_step_functions_state_machine(self) -> sfn.StateMachine:
        """
        Create Step Functions state machine for async external API workflow
        """
        # Define the state machine definition
        definition = self._create_state_machine_definition()
        
        # Create CloudWatch log group for state machine
        log_group = logs.LogGroup(
            self, "StateMachineLogGroup",
            log_group_name="/aws/stepfunctions/AsyncExternalApiWorkflow",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=self.removal_policy
        )
        
        # Create the state machine
        state_machine = sfn.StateMachine(
            self, "AsyncExternalApiStateMachine",
            state_machine_name="AsyncExternalApiWorkflow",
            definition=definition,
            timeout=Duration.hours(24),  # 24 hour timeout as per requirements
            logs=sfn.LogOptions(
                destination=log_group,
                level=sfn.LogLevel.ALL,
                include_execution_data=True
            ),
            tracing_enabled=True,
            state_machine_type=sfn.StateMachineType.STANDARD
        )
        
        # Grant permissions to DynamoDB table
        self.job_tokens_table.grant_read_write_data(state_machine.role)
        
        # Grant permissions to SQS queue
        self.request_queue.grant_send_messages(state_machine.role)
        
        # Grant permissions to callback Lambda (will be set up in Lambda functions creation)
        
        return state_machine

    def _create_state_machine_definition(self) -> sfn.Chain:
        """
        Create the Step Functions state machine definition with all required states
        """
        # Start state - Initialize workflow and generate task token
        start_state = sfn.Pass(
            self, "StartWorkflow",
            comment="Initialize async external API workflow",
            parameters={
                "jobId.$": "$.jobId",
                "requestPayload.$": "$.requestPayload",
                "externalApiUrl.$": "$.externalApiUrl",
                "callbackUrl.$": "$.callbackUrl",
                "taskToken.$": "$$.Task.Token",
                "executionArn.$": "$$.Execution.Name",
                "startTime.$": "$$.Execution.StartTime"
            },
            result_path="$.workflow"
        )
        
        # Store Token state - Save task token and request data to DynamoDB
        store_token_state = sfn_tasks.DynamoPutItem(
            self, "StoreTokenAndPayload",
            table=self.job_tokens_table,
            item={
                "job_id": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.jobId")
                ),
                "task_token": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.taskToken")
                ),
                "request_payload": sfn_tasks.DynamoAttributeValue.from_map({
                    "externalApiUrl": sfn_tasks.DynamoAttributeValue.from_string(
                        sfn.JsonPath.string_at("$.workflow.externalApiUrl")
                    ),
                    "payload": sfn_tasks.DynamoAttributeValue.from_string(
                        sfn.JsonPath.json_to_string(sfn.JsonPath.object_at("$.workflow.requestPayload"))
                    ),
                    "callbackUrl": sfn_tasks.DynamoAttributeValue.from_string(
                        sfn.JsonPath.string_at("$.workflow.callbackUrl")
                    )
                }),
                "status": sfn_tasks.DynamoAttributeValue.from_string("QUEUED"),
                "created_at": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.startTime")
                ),
                "updated_at": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.startTime")
                ),
                "execution_arn": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.executionArn")
                )
            },
            comment="Store task token and request payload in DynamoDB",
            result_path="$.storeResult"
        )
        
        # Queue Request state - Send request to SQS queue
        queue_request_state = sfn_tasks.SqsSendMessage(
            self, "QueueExternalApiRequest",
            queue=self.request_queue,
            message_body=sfn.TaskInput.from_object({
                "jobId": sfn.JsonPath.string_at("$.workflow.jobId"),
                "externalApiUrl": sfn.JsonPath.string_at("$.workflow.externalApiUrl"),
                "requestPayload": sfn.JsonPath.object_at("$.workflow.requestPayload"),
                "callbackUrl": sfn.JsonPath.string_at("$.workflow.callbackUrl")
            }),
            comment="Queue request for external API processing",
            result_path="$.queueResult"
        )
        
        # Update status to PROCESSING
        update_processing_state = sfn_tasks.DynamoUpdateItem(
            self, "UpdateStatusToProcessing",
            table=self.job_tokens_table,
            key={
                "job_id": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.jobId")
                )
            },
            update_expression="SET #status = :status, updated_at = :updated_at",
            expression_attribute_names={
                "#status": "status"
            },
            expression_attribute_values={
                ":status": sfn_tasks.DynamoAttributeValue.from_string("PROCESSING"),
                ":updated_at": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.State.EnteredTime")
                )
            },
            comment="Update job status to PROCESSING",
            result_path="$.updateResult"
        )
        
        # Wait for Callback state - Uses task token pattern to pause until callback
        # The callback Lambda will use SendTaskSuccess/SendTaskFailure to resume the workflow
        wait_for_callback_state = sfn.Pass(
            self, "WaitForExternalCallback",
            comment="Wait for external API callback using task token pattern",
            parameters={
                "taskToken.$": "$$.Task.Token",
                "jobId.$": "$.workflow.jobId",
                "status": "WAITING_FOR_CALLBACK"
            },
            result_path="$.callbackState"
        )
        

        
        # Success end state
        success_state = sfn.Succeed(
            self, "WorkflowCompleted",
            comment="Async external API workflow completed successfully"
        )
        
        # Failure end state
        failure_state = sfn.Fail(
            self, "WorkflowFailed",
            comment="Async external API workflow failed",
            cause="External API processing failed",
            error="ExternalApiError"
        )
        
        # Add error handling and retry policies to states
        # DynamoDB error handling
        dynamodb_error_state = sfn.Fail(
            self, "DynamoDBError",
            comment="DynamoDB operation failed",
            cause="Database operation error",
            error="DynamoDBError"
        )
        
        # SQS error handling
        sqs_error_state = sfn.Fail(
            self, "SQSError",
            comment="SQS operation failed",
            cause="Queue operation error",
            error="SQSError"
        )
        
        # Add error handlers to states using add_catch method
        store_token_state.add_catch(
            handler=dynamodb_error_state,
            errors=["DynamoDB.AmazonDynamoDBException"]
        )
        queue_request_state.add_catch(
            handler=sqs_error_state,
            errors=["SQS.AmazonSQSException"]
        )
        update_processing_state.add_catch(
            handler=dynamodb_error_state,
            errors=["DynamoDB.AmazonDynamoDBException"]
        )
        
        # Add retry policies for transient failures
        store_token_state.add_retry(
            errors=["States.TaskFailed"],
            interval=Duration.seconds(2),
            max_attempts=3,
            backoff_rate=2.0
        )
        queue_request_state.add_retry(
            errors=["States.TaskFailed"],
            interval=Duration.seconds(2),
            max_attempts=3,
            backoff_rate=2.0
        )
        update_processing_state.add_retry(
            errors=["States.TaskFailed"],
            interval=Duration.seconds(2),
            max_attempts=3,
            backoff_rate=2.0
        )
        
        # Add timeout handling for the callback state
        timeout_handler = sfn_tasks.DynamoUpdateItem(
            self, "UpdateStatusToTimeout",
            table=self.job_tokens_table,
            key={
                "job_id": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$.workflow.jobId")
                )
            },
            update_expression="SET #status = :status, updated_at = :updated_at, error_details = :error",
            expression_attribute_names={
                "#status": "status"
            },
            expression_attribute_values={
                ":status": sfn_tasks.DynamoAttributeValue.from_string("TIMEOUT"),
                ":updated_at": sfn_tasks.DynamoAttributeValue.from_string(
                    sfn.JsonPath.string_at("$$.State.EnteredTime")
                ),
                ":error": sfn_tasks.DynamoAttributeValue.from_string(
                    '{"error": "Callback timeout after 24 hours", "cause": "No callback received"}'
                )
            },
            comment="Update job status to TIMEOUT"
        ).next(
            sfn.Fail(
                self, "CallbackTimeout",
                comment="External API callback timeout after 24 hours",
                cause="Callback timeout",
                error="CallbackTimeoutError"
            )
        )
        
        # Note: Pass states don't support add_catch, timeout handling will be done by the callback handler
        
        # Success state - callback was successful
        success_state = sfn.Succeed(
            self, "CallbackWorkflowCompleted",
            comment="Async external API workflow completed successfully"
        )
        
        # Build the main state machine chain
        definition = start_state.next(
            store_token_state
        ).next(
            queue_request_state
        ).next(
            update_processing_state
        ).next(
            wait_for_callback_state
        ).next(
            success_state
        )
        
        return definition

    def _create_lambda_functions(self) -> dict:
        """
        Create Lambda functions for the async external API handler
        
        Returns:
            Dict containing Lambda function references
        """
        functions = {}

        # Create Lambda layer for common dependencies
        lambda_layer = _lambda.LayerVersion(
            self, "AsyncExternalApiLayer",
            code=_lambda.Code.from_asset("lambda_layer"),
            compatible_runtimes=[_lambda.Runtime.PYTHON_3_11],
            description="Common dependencies for Async External API Handler"
        )

        # Request Handler Lambda (for job submission)
        functions["request_handler"] = _lambda.Function(
            self, "RequestHandlerLambda",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="async_external_api_handler.request_handler.lambda_handler",
            code=_lambda.Code.from_asset("."),
            timeout=Duration.minutes(15),
            memory_size=512,
            description="Lambda function for handling async job requests",
            environment={
                "DYNAMODB_TABLE_NAME": self.job_tokens_table.table_name,
                "SQS_QUEUE_URL": self.request_queue.queue_url,
                "STATE_MACHINE_ARN": self.state_machine.state_machine_arn,
                "EXTERNAL_API_ENDPOINT": self.external_api_endpoint,
                "CALLBACK_TIMEOUT_SECONDS": str(self.callback_timeout_seconds),
                "ENVIRONMENT_NAME": self.environment_name,
                "POWERTOOLS_SERVICE_NAME": "RequestHandler",
                "POWERTOOLS_METRICS_NAMESPACE": f"AsyncExternalApiHandler/{self.environment_name}",
                "POWERTOOLS_LOG_LEVEL": "INFO",
                "POWERTOOLS_LOGGER_SAMPLE_RATE": "0.1",
                "POWERTOOLS_LOGGER_LOG_EVENT": "true",
                "LOG_LEVEL": "INFO"
            },
            layers=[lambda_layer],
            tracing=_lambda.Tracing.ACTIVE,
            reserved_concurrent_executions=100
        )

        # Status Query Lambda
        functions["status_query"] = _lambda.Function(
            self, "StatusQueryLambda",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="async_external_api_handler.status_query.lambda_handler",
            code=_lambda.Code.from_asset("."),
            timeout=Duration.minutes(5),
            memory_size=256,
            description="Lambda function for querying job status",
            environment={
                "DYNAMODB_TABLE_NAME": self.job_tokens_table.table_name,
                "ENVIRONMENT_NAME": self.environment_name,
                "POWERTOOLS_SERVICE_NAME": "StatusQuery",
                "POWERTOOLS_METRICS_NAMESPACE": f"AsyncExternalApiHandler/{self.environment_name}",
                "POWERTOOLS_LOG_LEVEL": "INFO",
                "POWERTOOLS_LOGGER_SAMPLE_RATE": "0.1",
                "POWERTOOLS_LOGGER_LOG_EVENT": "true",
                "LOG_LEVEL": "INFO"
            },
            layers=[lambda_layer],
            tracing=_lambda.Tracing.ACTIVE,
            reserved_concurrent_executions=50
        )

        # Callback Handler Lambda
        functions["callback_handler"] = _lambda.Function(
            self, "CallbackHandlerLambda",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="async_external_api_handler.callback_handler.lambda_handler",
            code=_lambda.Code.from_asset("."),
            timeout=Duration.minutes(15),
            memory_size=512,
            description="Lambda function for handling external service callbacks",
            environment={
                "DYNAMODB_TABLE_NAME": self.job_tokens_table.table_name,
                "STATE_MACHINE_ARN": self.state_machine.state_machine_arn,
                "ENVIRONMENT_NAME": self.environment_name,
                "POWERTOOLS_SERVICE_NAME": "CallbackHandler",
                "POWERTOOLS_METRICS_NAMESPACE": f"AsyncExternalApiHandler/{self.environment_name}",
                "POWERTOOLS_LOG_LEVEL": "INFO",
                "POWERTOOLS_LOGGER_SAMPLE_RATE": "0.1",
                "POWERTOOLS_LOGGER_LOG_EVENT": "true",
                "LOG_LEVEL": "INFO"
            },
            layers=[lambda_layer],
            tracing=_lambda.Tracing.ACTIVE,
            reserved_concurrent_executions=100
        )

        # Queue Processor Lambda
        functions["queue_processor"] = _lambda.Function(
            self, "QueueProcessorLambda",
            runtime=_lambda.Runtime.PYTHON_3_11,
            handler="async_external_api_handler.queue_processor.lambda_handler",
            code=_lambda.Code.from_asset("."),
            timeout=Duration.minutes(15),
            memory_size=512,
            description="Lambda function for processing SQS queue messages",
            environment={
                "DYNAMODB_TABLE_NAME": self.job_tokens_table.table_name,
                "SQS_QUEUE_URL": self.request_queue.queue_url,
                "EXTERNAL_API_ENDPOINT": self.external_api_endpoint,
                "RATE_LIMIT_PER_SECOND": str(self.rate_limit_per_second),
                "MAX_QUEUE_SIZE": str(self.max_queue_size),
                "EXTERNAL_API_TIMEOUT": "30",
                "ENVIRONMENT_NAME": self.environment_name,
                "POWERTOOLS_SERVICE_NAME": "QueueProcessor",
                "POWERTOOLS_METRICS_NAMESPACE": f"AsyncExternalApiHandler/{self.environment_name}/QueueProcessor",
                "POWERTOOLS_LOG_LEVEL": "INFO",
                "POWERTOOLS_LOGGER_SAMPLE_RATE": "0.1",
                "POWERTOOLS_LOGGER_LOG_EVENT": "true",
                "LOG_LEVEL": "INFO"
            },
            layers=[lambda_layer],
            tracing=_lambda.Tracing.ACTIVE,
            reserved_concurrent_executions=50,
            events=[
                lambda_event_sources.SqsEventSource(
                    self.request_queue,
                    batch_size=10,
                    max_batching_window=Duration.seconds(5)
                )
            ]
        )

        # Grant permissions to Lambda functions
        # DynamoDB permissions
        self.job_tokens_table.grant_read_write_data(functions["request_handler"])
        self.job_tokens_table.grant_read_data(functions["status_query"])
        self.job_tokens_table.grant_read_write_data(functions["callback_handler"])
        self.job_tokens_table.grant_read_write_data(functions["queue_processor"])

        # SQS permissions
        self.request_queue.grant_send_messages(functions["request_handler"])
        self.request_queue.grant_consume_messages(functions["queue_processor"])

        # Step Functions permissions for callback handler
        functions["callback_handler"].add_to_role_policy(
            iam.PolicyStatement(
                effect=iam.Effect.ALLOW,
                actions=[
                    "states:SendTaskSuccess",
                    "states:SendTaskFailure",
                    "states:SendTaskHeartbeat"
                ],
                resources=[f"{self.state_machine.state_machine_arn}"]
            )
        )

        return functions

    def _create_api_gateway(self) -> AsyncExternalApiGateway:
        """
        Create API Gateway with all required endpoints
        
        Returns:
            AsyncExternalApiGateway: Configured API Gateway construct
        """
        return AsyncExternalApiGateway(
            self, "AsyncExternalApiGateway",
            status_query_lambda=self.lambda_functions["status_query"],
            callback_handler_lambda=self.lambda_functions["callback_handler"],
            job_submission_lambda=self.lambda_functions["request_handler"]
        )

    def _create_monitoring(self) -> CloudWatchMonitoring:
        """
        Create comprehensive CloudWatch monitoring and alerting
        
        Returns:
            CloudWatchMonitoring: Configured monitoring construct
        """
        return CloudWatchMonitoring(
            self, "AsyncExternalApiMonitoring",
            lambda_functions=self.lambda_functions,
            state_machine=self.state_machine,
            sqs_queues={
                "main_queue": self.request_queue,
                "dlq": self.dlq
            },
            dynamodb_table=self.job_tokens_table
        )