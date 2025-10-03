"""
API Gateway construct for Async External API Handler
"""
from aws_cdk import (
    aws_apigateway as apigateway,
    aws_lambda as _lambda,
    aws_iam as iam,
    aws_logs as logs,
    Duration,
    RemovalPolicy,
    Size
)
from constructs import Construct
from typing import Dict, Any


class AsyncExternalApiGateway(Construct):
    """
    API Gateway construct with all required endpoints for async external API handling
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        status_query_lambda: _lambda.Function,
        callback_handler_lambda: _lambda.Function,
        job_submission_lambda: _lambda.Function,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.status_query_lambda = status_query_lambda
        self.callback_handler_lambda = callback_handler_lambda
        self.job_submission_lambda = job_submission_lambda

        # Create CloudWatch log group for API Gateway
        self.api_log_group = logs.LogGroup(
            self, "ApiGatewayLogGroup",
            log_group_name="/aws/apigateway/AsyncExternalApiHandler",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY
        )

        # Create the REST API
        self.api = self._create_rest_api()

        # Create request/response models
        self.models = self._create_api_models()

        # Create API resources and methods
        self._create_api_resources()

        # Create deployment
        self.deployment = self._create_deployment()

    def _create_rest_api(self) -> apigateway.RestApi:
        """
        Create the main REST API Gateway
        
        Returns:
            RestApi: Configured API Gateway instance
        """
        api = apigateway.RestApi(
            self, "AsyncExternalApiRestApi",
            rest_api_name="async-external-api-handler",
            description="REST API for Async External API Handler",
            
            # Enable CORS for all origins (can be restricted in production)
            default_cors_preflight_options=apigateway.CorsOptions(
                allow_origins=apigateway.Cors.ALL_ORIGINS,
                allow_methods=apigateway.Cors.ALL_METHODS,
                allow_headers=[
                    "Content-Type",
                    "X-Amz-Date",
                    "Authorization",
                    "X-Api-Key",
                    "X-Amz-Security-Token",
                    "X-Amz-User-Agent"
                ],
                max_age=Duration.minutes(10)
            ),
            
            # API Gateway configuration
            endpoint_configuration=apigateway.EndpointConfiguration(
                types=[apigateway.EndpointType.REGIONAL]
            ),
            
            # Enable CloudWatch logging
            cloud_watch_role=True,
            deploy=False,  # We'll create deployment manually
            
            # Request/response configuration
            min_compression_size=Size.bytes(1024),
            
            # Binary media types (if needed for file uploads)
            binary_media_types=[
                "application/octet-stream",
                "image/*",
                "multipart/form-data"
            ]
        )

        # Configure method response headers for CORS
        api.add_gateway_response(
            "default-4xx",
            type=apigateway.ResponseType.DEFAULT_4_XX,
            response_headers={
                "Access-Control-Allow-Origin": "'*'",
                "Access-Control-Allow-Headers": "'Content-Type,X-Amz-Date,Authorization,X-Api-Key,X-Amz-Security-Token'",
                "Access-Control-Allow-Methods": "'GET,POST,OPTIONS'"
            }
        )

        api.add_gateway_response(
            "default-5xx",
            type=apigateway.ResponseType.DEFAULT_5_XX,
            response_headers={
                "Access-Control-Allow-Origin": "'*'",
                "Access-Control-Allow-Headers": "'Content-Type,X-Amz-Date,Authorization,X-Api-Key,X-Amz-Security-Token'",
                "Access-Control-Allow-Methods": "'GET,POST,OPTIONS'"
            }
        )

        return api

    def _create_api_models(self) -> Dict[str, apigateway.Model]:
        """
        Create request/response models for API validation
        
        Returns:
            Dict containing API models
        """
        models = {}

        # Job submission request model
        models["job_request"] = self.api.add_model(
            "JobRequestModel",
            content_type="application/json",
            model_name="JobRequest",
            schema=apigateway.JsonSchema(
                schema=apigateway.JsonSchemaVersion.DRAFT4,
                title="Job Request",
                type=apigateway.JsonSchemaType.OBJECT,
                properties={
                    "external_api_url": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        format="uri",
                        description="URL of the external API to call"
                    ),
                    "payload": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.OBJECT,
                        description="Payload to send to external API"
                    ),
                    "callback_url": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        format="uri",
                        description="URL for external service to send callback"
                    ),
                    "timeout_seconds": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.INTEGER,
                        minimum=60,
                        maximum=86400,  # 24 hours
                        description="Timeout in seconds (default: 86400)"
                    ),
                    "metadata": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.OBJECT,
                        description="Optional metadata for the job"
                    )
                },
                required=["external_api_url", "payload", "callback_url"]
            )
        )

        # Job response model
        models["job_response"] = self.api.add_model(
            "JobResponseModel",
            content_type="application/json",
            model_name="JobResponse",
            schema=apigateway.JsonSchema(
                schema=apigateway.JsonSchemaVersion.DRAFT4,
                title="Job Response",
                type=apigateway.JsonSchemaType.OBJECT,
                properties={
                    "status": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        enum=["success", "error"]
                    ),
                    "data": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.OBJECT,
                        properties={
                            "job_id": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                format="uuid"
                            ),
                            "status": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                enum=["pending", "queued", "processing", "completed", "failed", "timeout"]
                            ),
                            "created_at": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                format="date-time"
                            )
                        }
                    ),
                    "message": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING
                    )
                }
            )
        )

        # Status response model
        models["status_response"] = self.api.add_model(
            "StatusResponseModel",
            content_type="application/json",
            model_name="StatusResponse",
            schema=apigateway.JsonSchema(
                schema=apigateway.JsonSchemaVersion.DRAFT4,
                title="Status Response",
                type=apigateway.JsonSchemaType.OBJECT,
                properties={
                    "status": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        enum=["success", "error"]
                    ),
                    "data": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.OBJECT,
                        properties={
                            "job_id": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                format="uuid"
                            ),
                            "status": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                enum=["pending", "queued", "processing", "completed", "failed", "timeout"]
                            ),
                            "created_at": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                format="date-time"
                            ),
                            "updated_at": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                format="date-time"
                            ),
                            "result": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.OBJECT,
                                description="Result data for completed jobs"
                            ),
                            "error_details": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.OBJECT,
                                description="Error details for failed jobs"
                            ),
                            "estimated_completion": apigateway.JsonSchema(
                                type=apigateway.JsonSchemaType.STRING,
                                format="date-time",
                                description="Estimated completion time for in-progress jobs"
                            )
                        }
                    )
                }
            )
        )

        # Callback request model
        models["callback_request"] = self.api.add_model(
            "CallbackRequestModel",
            content_type="application/json",
            model_name="CallbackRequest",
            schema=apigateway.JsonSchema(
                schema=apigateway.JsonSchemaVersion.DRAFT4,
                title="Callback Request",
                type=apigateway.JsonSchemaType.OBJECT,
                properties={
                    "job_id": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        format="uuid",
                        description="Job identifier"
                    ),
                    "status": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        description="Callback status from external service"
                    ),
                    "result": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.OBJECT,
                        description="Result data from external service"
                    ),
                    "error": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        description="Error message if callback indicates failure"
                    )
                },
                required=["job_id", "status"]
            )
        )

        # Error response model
        models["error_response"] = self.api.add_model(
            "ErrorResponseModel",
            content_type="application/json",
            model_name="ErrorResponse",
            schema=apigateway.JsonSchema(
                schema=apigateway.JsonSchemaVersion.DRAFT4,
                title="Error Response",
                type=apigateway.JsonSchemaType.OBJECT,
                properties={
                    "status": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING,
                        enum=["error"]
                    ),
                    "message": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING
                    ),
                    "error_code": apigateway.JsonSchema(
                        type=apigateway.JsonSchemaType.STRING
                    )
                }
            )
        )

        return models

    def _create_api_resources(self) -> None:
        """
        Create API resources and methods with Lambda integrations
        """
        # Create /jobs resource
        jobs_resource = self.api.root.add_resource("jobs")
        
        # POST /jobs - Submit new job
        self._create_job_submission_method(jobs_resource)
        
        # Create /jobs/{jobId} resource for status queries
        job_id_resource = jobs_resource.add_resource("{jobId}")
        
        # GET /jobs/{jobId} - Query job status
        self._create_status_query_method(job_id_resource)
        
        # Create /callbacks resource
        callbacks_resource = self.api.root.add_resource("callbacks")
        
        # POST /callbacks - Handle external service callbacks
        self._create_callback_method(callbacks_resource)

    def _create_job_submission_method(self, resource: apigateway.Resource) -> None:
        """
        Create POST /jobs method for job submission
        
        Args:
            resource: API Gateway resource to add method to
        """
        # Create Lambda integration
        integration = apigateway.LambdaIntegration(
            self.job_submission_lambda,
            proxy=True,
            integration_responses=[
                apigateway.IntegrationResponse(
                    status_code="200",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                ),
                apigateway.IntegrationResponse(
                    status_code="400",
                    selection_pattern=".*Bad Request.*",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                ),
                apigateway.IntegrationResponse(
                    status_code="500",
                    selection_pattern=".*Internal Server Error.*",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                )
            ]
        )

        # Add POST method
        method = resource.add_method(
            "POST",
            integration,
            method_responses=[
                apigateway.MethodResponse(
                    status_code="200",
                    response_models={
                        "application/json": self.models["job_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                ),
                apigateway.MethodResponse(
                    status_code="400",
                    response_models={
                        "application/json": self.models["error_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                ),
                apigateway.MethodResponse(
                    status_code="500",
                    response_models={
                        "application/json": self.models["error_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                )
            ],
            request_models={
                "application/json": self.models["job_request"]
            },
            request_validator=apigateway.RequestValidator(
                self, "JobSubmissionValidator",
                rest_api=self.api,
                validate_request_body=True,
                validate_request_parameters=False
            )
        )

        # Grant API Gateway permission to invoke Lambda
        self.job_submission_lambda.add_permission(
            "ApiGatewayJobSubmissionInvoke",
            principal=iam.ServicePrincipal("apigateway.amazonaws.com"),
            source_arn=f"{self.api.arn_for_execute_api()}/*/*"
        )

    def _create_status_query_method(self, resource: apigateway.Resource) -> None:
        """
        Create GET /jobs/{jobId} method for status queries
        
        Args:
            resource: API Gateway resource to add method to
        """
        # Create Lambda integration
        integration = apigateway.LambdaIntegration(
            self.status_query_lambda,
            proxy=True,
            integration_responses=[
                apigateway.IntegrationResponse(
                    status_code="200",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                ),
                apigateway.IntegrationResponse(
                    status_code="404",
                    selection_pattern=".*Not Found.*",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                ),
                apigateway.IntegrationResponse(
                    status_code="500",
                    selection_pattern=".*Internal Server Error.*",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                )
            ]
        )

        # Add GET method
        method = resource.add_method(
            "GET",
            integration,
            method_responses=[
                apigateway.MethodResponse(
                    status_code="200",
                    response_models={
                        "application/json": self.models["status_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                ),
                apigateway.MethodResponse(
                    status_code="404",
                    response_models={
                        "application/json": self.models["error_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                ),
                apigateway.MethodResponse(
                    status_code="500",
                    response_models={
                        "application/json": self.models["error_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                )
            ],
            request_parameters={
                "method.request.path.jobId": True
            },
            request_validator=apigateway.RequestValidator(
                self, "StatusQueryValidator",
                rest_api=self.api,
                validate_request_body=False,
                validate_request_parameters=True
            )
        )

        # Grant API Gateway permission to invoke Lambda
        self.status_query_lambda.add_permission(
            "ApiGatewayStatusQueryInvoke",
            principal=iam.ServicePrincipal("apigateway.amazonaws.com"),
            source_arn=f"{self.api.arn_for_execute_api()}/*/*"
        )

    def _create_callback_method(self, resource: apigateway.Resource) -> None:
        """
        Create POST /callbacks method for external service callbacks
        
        Args:
            resource: API Gateway resource to add method to
        """
        # Create Lambda integration
        integration = apigateway.LambdaIntegration(
            self.callback_handler_lambda,
            proxy=True,
            integration_responses=[
                apigateway.IntegrationResponse(
                    status_code="200",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                ),
                apigateway.IntegrationResponse(
                    status_code="400",
                    selection_pattern=".*Bad Request.*",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                ),
                apigateway.IntegrationResponse(
                    status_code="500",
                    selection_pattern=".*Internal Server Error.*",
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": "'*'"
                    }
                )
            ]
        )

        # Add POST method
        method = resource.add_method(
            "POST",
            integration,
            method_responses=[
                apigateway.MethodResponse(
                    status_code="200",
                    response_models={
                        "application/json": self.models["job_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                ),
                apigateway.MethodResponse(
                    status_code="400",
                    response_models={
                        "application/json": self.models["error_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                ),
                apigateway.MethodResponse(
                    status_code="500",
                    response_models={
                        "application/json": self.models["error_response"]
                    },
                    response_parameters={
                        "method.response.header.Access-Control-Allow-Origin": True
                    }
                )
            ],
            request_models={
                "application/json": self.models["callback_request"]
            },
            request_validator=apigateway.RequestValidator(
                self, "CallbackValidator",
                rest_api=self.api,
                validate_request_body=True,
                validate_request_parameters=False
            )
        )

        # Grant API Gateway permission to invoke Lambda
        self.callback_handler_lambda.add_permission(
            "ApiGatewayCallbackInvoke",
            principal=iam.ServicePrincipal("apigateway.amazonaws.com"),
            source_arn=f"{self.api.arn_for_execute_api()}/*/*"
        )

    def _create_deployment(self) -> apigateway.Deployment:
        """
        Create API Gateway deployment
        
        Returns:
            Deployment: API Gateway deployment
        """
        deployment = apigateway.Deployment(
            self, "ApiDeployment",
            api=self.api,
            description="Deployment for Async External API Handler"
        )

        # Create stage
        stage = apigateway.Stage(
            self, "ApiStage",
            deployment=deployment,
            stage_name="prod",
            
            # Enable logging
            access_log_destination=apigateway.LogGroupLogDestination(self.api_log_group),
            access_log_format=apigateway.AccessLogFormat.json_with_standard_fields(
                caller=True,
                http_method=True,
                ip=True,
                protocol=True,
                request_time=True,
                resource_path=True,
                response_length=True,
                status=True,
                user=True
            ),
            
            # Enable detailed CloudWatch metrics
            metrics_enabled=True,
            logging_level=apigateway.MethodLoggingLevel.INFO,
            data_trace_enabled=True,
            
            # Throttling configuration
            throttling_rate_limit=1000,  # requests per second
            throttling_burst_limit=2000,  # burst capacity
            
            # Caching configuration (disabled for development)
            caching_enabled=False
        )

        return deployment

    @property
    def api_url(self) -> str:
        """
        Get the API Gateway URL
        
        Returns:
            str: API Gateway URL
        """
        return self.api.url

    @property
    def api_id(self) -> str:
        """
        Get the API Gateway ID
        
        Returns:
            str: API Gateway ID
        """
        return self.api.rest_api_id