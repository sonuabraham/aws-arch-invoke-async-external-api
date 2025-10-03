"""
Deployment validation tests for Async External API Handler CDK Stack
"""
import json
import boto3
import pytest
import requests
from typing import Dict, Any, Optional
from moto import mock_dynamodb, mock_sqs, mock_lambda, mock_stepfunctions, mock_apigateway
import os
import subprocess


class DeploymentValidator:
    """
    Validates deployed CDK stack components
    """
    
    def __init__(self, stack_name: str, region: str = "us-east-1"):
        self.stack_name = stack_name
        self.region = region
        self.cloudformation = boto3.client("cloudformation", region_name=region)
        self.dynamodb = boto3.client("dynamodb", region_name=region)
        self.sqs = boto3.client("sqs", region_name=region)
        self.lambda_client = boto3.client("lambda", region_name=region)
        self.stepfunctions = boto3.client("stepfunctions", region_name=region)
        self.apigateway = boto3.client("apigateway", region_name=region)
        
    def get_stack_outputs(self) -> Dict[str, str]:
        """
        Get CloudFormation stack outputs
        
        Returns:
            Dict of stack outputs
        """
        try:
            response = self.cloudformation.describe_stacks(StackName=self.stack_name)
            stacks = response.get("Stacks", [])
            
            if not stacks:
                raise ValueError(f"Stack {self.stack_name} not found")
            
            outputs = {}
            for output in stacks[0].get("Outputs", []):
                outputs[output["OutputKey"]] = output["OutputValue"]
            
            return outputs
            
        except Exception as e:
            raise RuntimeError(f"Failed to get stack outputs: {e}")
    
    def get_stack_resources(self) -> Dict[str, Any]:
        """
        Get CloudFormation stack resources
        
        Returns:
            Dict of stack resources
        """
        try:
            response = self.cloudformation.describe_stack_resources(StackName=self.stack_name)
            resources = {}
            
            for resource in response.get("StackResources", []):
                resource_type = resource["ResourceType"]
                logical_id = resource["LogicalResourceId"]
                physical_id = resource["PhysicalResourceId"]
                
                if resource_type not in resources:
                    resources[resource_type] = {}
                
                resources[resource_type][logical_id] = {
                    "physical_id": physical_id,
                    "status": resource["ResourceStatus"]
                }
            
            return resources
            
        except Exception as e:
            raise RuntimeError(f"Failed to get stack resources: {e}")
    
    def validate_dynamodb_table(self, table_name: str) -> bool:
        """
        Validate DynamoDB table configuration
        
        Args:
            table_name: DynamoDB table name
            
        Returns:
            True if table is properly configured
        """
        try:
            response = self.dynamodb.describe_table(TableName=table_name)
            table = response["Table"]
            
            # Check table status
            if table["TableStatus"] != "ACTIVE":
                raise ValueError(f"Table {table_name} is not active: {table['TableStatus']}")
            
            # Check key schema
            key_schema = {item["AttributeName"]: item["KeyType"] for item in table["KeySchema"]}
            if "job_id" not in key_schema or key_schema["job_id"] != "HASH":
                raise ValueError("Table missing required partition key 'job_id'")
            
            # Check billing mode
            if table["BillingModeSummary"]["BillingMode"] != "PAY_PER_REQUEST":
                raise ValueError("Table should use PAY_PER_REQUEST billing mode")
            
            # Check encryption
            if "SSEDescription" not in table or table["SSEDescription"]["Status"] != "ENABLED":
                raise ValueError("Table encryption should be enabled")
            
            return True
            
        except Exception as e:
            raise RuntimeError(f"DynamoDB table validation failed: {e}")
    
    def validate_sqs_queue(self, queue_url: str) -> bool:
        """
        Validate SQS queue configuration
        
        Args:
            queue_url: SQS queue URL
            
        Returns:
            True if queue is properly configured
        """
        try:
            response = self.sqs.get_queue_attributes(
                QueueUrl=queue_url,
                AttributeNames=["All"]
            )
            attributes = response["Attributes"]
            
            # Check visibility timeout
            visibility_timeout = int(attributes.get("VisibilityTimeout", 0))
            if visibility_timeout != 300:  # 5 minutes
                raise ValueError(f"Expected visibility timeout 300, got {visibility_timeout}")
            
            # Check message retention
            retention_period = int(attributes.get("MessageRetentionPeriod", 0))
            if retention_period != 1209600:  # 14 days
                raise ValueError(f"Expected retention period 1209600, got {retention_period}")
            
            # Check dead letter queue configuration
            if "RedrivePolicy" not in attributes:
                raise ValueError("Queue should have dead letter queue configured")
            
            redrive_policy = json.loads(attributes["RedrivePolicy"])
            if redrive_policy.get("maxReceiveCount") != 3:
                raise ValueError("Expected maxReceiveCount 3 for dead letter queue")
            
            return True
            
        except Exception as e:
            raise RuntimeError(f"SQS queue validation failed: {e}")
    
    def validate_lambda_function(self, function_name: str, expected_env_vars: Dict[str, str]) -> bool:
        """
        Validate Lambda function configuration
        
        Args:
            function_name: Lambda function name
            expected_env_vars: Expected environment variables
            
        Returns:
            True if function is properly configured
        """
        try:
            response = self.lambda_client.get_function(FunctionName=function_name)
            config = response["Configuration"]
            
            # Check runtime
            if config["Runtime"] != "python3.11":
                raise ValueError(f"Expected runtime python3.11, got {config['Runtime']}")
            
            # Check timeout
            if config["Timeout"] < 300:  # At least 5 minutes
                raise ValueError(f"Function timeout too low: {config['Timeout']}")
            
            # Check environment variables
            env_vars = config.get("Environment", {}).get("Variables", {})
            for key, expected_value in expected_env_vars.items():
                if key not in env_vars:
                    raise ValueError(f"Missing environment variable: {key}")
                if expected_value and env_vars[key] != expected_value:
                    raise ValueError(f"Environment variable {key} mismatch: expected {expected_value}, got {env_vars[key]}")
            
            # Check tracing
            if config.get("TracingConfig", {}).get("Mode") != "Active":
                raise ValueError("X-Ray tracing should be enabled")
            
            return True
            
        except Exception as e:
            raise RuntimeError(f"Lambda function validation failed: {e}")
    
    def validate_step_functions_state_machine(self, state_machine_arn: str) -> bool:
        """
        Validate Step Functions state machine configuration
        
        Args:
            state_machine_arn: State machine ARN
            
        Returns:
            True if state machine is properly configured
        """
        try:
            response = self.stepfunctions.describe_state_machine(stateMachineArn=state_machine_arn)
            
            # Check status
            if response["status"] != "ACTIVE":
                raise ValueError(f"State machine not active: {response['status']}")
            
            # Check type
            if response["type"] != "STANDARD":
                raise ValueError(f"Expected STANDARD state machine, got {response['type']}")
            
            # Check logging configuration
            logging_config = response.get("loggingConfiguration", {})
            if not logging_config.get("destinations"):
                raise ValueError("State machine should have logging configured")
            
            # Check tracing
            if not response.get("tracingConfiguration", {}).get("enabled"):
                raise ValueError("State machine tracing should be enabled")
            
            return True
            
        except Exception as e:
            raise RuntimeError(f"Step Functions validation failed: {e}")
    
    def validate_api_gateway(self, api_id: str) -> bool:
        """
        Validate API Gateway configuration
        
        Args:
            api_id: API Gateway ID
            
        Returns:
            True if API Gateway is properly configured
        """
        try:
            # Get API details
            response = self.apigateway.get_rest_api(restApiId=api_id)
            
            # Check API name
            if "AsyncExternalApi" not in response["name"]:
                raise ValueError(f"Unexpected API name: {response['name']}")
            
            # Get resources
            resources_response = self.apigateway.get_resources(restApiId=api_id)
            resources = resources_response["items"]
            
            # Check required endpoints
            required_paths = ["/jobs", "/callbacks"]
            found_paths = [resource.get("pathPart") for resource in resources if resource.get("pathPart")]
            
            for required_path in required_paths:
                if required_path not in found_paths:
                    raise ValueError(f"Missing required API path: {required_path}")
            
            return True
            
        except Exception as e:
            raise RuntimeError(f"API Gateway validation failed: {e}")


class TestDeploymentValidation:
    """
    Test cases for deployment validation
    """
    
    @pytest.fixture
    def stack_name(self):
        """Get stack name from environment or use default"""
        return os.getenv("STACK_NAME", "AsyncExternalApiStack-dev")
    
    @pytest.fixture
    def validator(self, stack_name):
        """Create deployment validator instance"""
        return DeploymentValidator(stack_name)
    
    def test_stack_exists(self, validator):
        """Test that the CloudFormation stack exists and is in good state"""
        try:
            outputs = validator.get_stack_outputs()
            assert outputs, "Stack should have outputs"
            
            resources = validator.get_stack_resources()
            assert resources, "Stack should have resources"
            
            # Check that all resources are in CREATE_COMPLETE or UPDATE_COMPLETE state
            for resource_type, resources_of_type in resources.items():
                for logical_id, resource_info in resources_of_type.items():
                    status = resource_info["status"]
                    assert status in ["CREATE_COMPLETE", "UPDATE_COMPLETE"], \
                        f"Resource {logical_id} has unexpected status: {status}"
            
        except Exception as e:
            pytest.fail(f"Stack validation failed: {e}")
    
    def test_dynamodb_table_configuration(self, validator):
        """Test DynamoDB table is properly configured"""
        try:
            outputs = validator.get_stack_outputs()
            table_name = None
            
            # Find table name in outputs
            for key, value in outputs.items():
                if "dynamodb" in key.lower() or "table" in key.lower():
                    table_name = value
                    break
            
            if not table_name:
                # Try to get from resources
                resources = validator.get_stack_resources()
                dynamodb_resources = resources.get("AWS::DynamoDB::Table", {})
                if dynamodb_resources:
                    table_name = list(dynamodb_resources.values())[0]["physical_id"]
            
            assert table_name, "Could not find DynamoDB table name"
            assert validator.validate_dynamodb_table(table_name)
            
        except Exception as e:
            pytest.fail(f"DynamoDB validation failed: {e}")
    
    def test_sqs_queue_configuration(self, validator):
        """Test SQS queue is properly configured"""
        try:
            outputs = validator.get_stack_outputs()
            queue_url = None
            
            # Find queue URL in outputs
            for key, value in outputs.items():
                if "sqs" in key.lower() or "queue" in key.lower():
                    queue_url = value
                    break
            
            assert queue_url, "Could not find SQS queue URL"
            assert validator.validate_sqs_queue(queue_url)
            
        except Exception as e:
            pytest.fail(f"SQS validation failed: {e}")
    
    def test_lambda_functions_configuration(self, validator):
        """Test Lambda functions are properly configured"""
        try:
            resources = validator.get_stack_resources()
            lambda_resources = resources.get("AWS::Lambda::Function", {})
            
            assert lambda_resources, "No Lambda functions found"
            
            # Expected environment variables for different function types
            common_env_vars = {
                "POWERTOOLS_SERVICE_NAME": None,  # Should exist but value varies
                "POWERTOOLS_METRICS_NAMESPACE": None,
                "LOG_LEVEL": "INFO"
            }
            
            for logical_id, resource_info in lambda_resources.items():
                function_name = resource_info["physical_id"]
                
                # Determine expected env vars based on function type
                expected_env_vars = common_env_vars.copy()
                if "RequestHandler" in logical_id:
                    expected_env_vars["DYNAMODB_TABLE_NAME"] = None
                    expected_env_vars["SQS_QUEUE_URL"] = None
                elif "StatusQuery" in logical_id:
                    expected_env_vars["DYNAMODB_TABLE_NAME"] = None
                elif "CallbackHandler" in logical_id:
                    expected_env_vars["DYNAMODB_TABLE_NAME"] = None
                elif "QueueProcessor" in logical_id:
                    expected_env_vars["DYNAMODB_TABLE_NAME"] = None
                    expected_env_vars["SQS_QUEUE_URL"] = None
                    expected_env_vars["RATE_LIMIT_PER_SECOND"] = None
                
                assert validator.validate_lambda_function(function_name, expected_env_vars)
            
        except Exception as e:
            pytest.fail(f"Lambda validation failed: {e}")
    
    def test_step_functions_state_machine(self, validator):
        """Test Step Functions state machine is properly configured"""
        try:
            outputs = validator.get_stack_outputs()
            state_machine_arn = None
            
            # Find state machine ARN in outputs
            for key, value in outputs.items():
                if "state" in key.lower() or "stepfunctions" in key.lower():
                    state_machine_arn = value
                    break
            
            if not state_machine_arn:
                # Try to get from resources
                resources = validator.get_stack_resources()
                sfn_resources = resources.get("AWS::StepFunctions::StateMachine", {})
                if sfn_resources:
                    state_machine_arn = list(sfn_resources.values())[0]["physical_id"]
            
            assert state_machine_arn, "Could not find Step Functions state machine ARN"
            assert validator.validate_step_functions_state_machine(state_machine_arn)
            
        except Exception as e:
            pytest.fail(f"Step Functions validation failed: {e}")
    
    def test_api_gateway_configuration(self, validator):
        """Test API Gateway is properly configured"""
        try:
            outputs = validator.get_stack_outputs()
            api_url = None
            
            # Find API Gateway URL in outputs
            for key, value in outputs.items():
                if "api" in key.lower() and "url" in key.lower():
                    api_url = value
                    break
            
            assert api_url, "Could not find API Gateway URL"
            
            # Extract API ID from URL
            # URL format: https://{api-id}.execute-api.{region}.amazonaws.com/{stage}/
            api_id = api_url.split("//")[1].split(".")[0]
            
            assert validator.validate_api_gateway(api_id)
            
        except Exception as e:
            pytest.fail(f"API Gateway validation failed: {e}")
    
    def test_stack_outputs_completeness(self, validator):
        """Test that all expected stack outputs are present"""
        try:
            outputs = validator.get_stack_outputs()
            
            # Expected output keys (case-insensitive check)
            expected_outputs = [
                "api-gateway-url",
                "state-machine-arn", 
                "dynamodb-table-name",
                "sqs-queue-url",
                "environment-name"
            ]
            
            output_keys_lower = [key.lower() for key in outputs.keys()]
            
            for expected in expected_outputs:
                found = any(expected in key for key in output_keys_lower)
                assert found, f"Missing expected output: {expected}"
            
        except Exception as e:
            pytest.fail(f"Stack outputs validation failed: {e}")


def test_cdk_synthesis():
    """Test that CDK stack can be synthesized without errors"""
    try:
        # Set environment variables for synthesis
        env = os.environ.copy()
        env["ENVIRONMENT_NAME"] = "test"
        
        result = subprocess.run([
            "cdk", "synth", "AsyncExternalApiStack-test"
        ], env=env, capture_output=True, text=True, check=True)
        
        assert result.returncode == 0, f"CDK synthesis failed: {result.stderr}"
        assert "Resources:" in result.stdout, "Synthesized template should contain resources"
        
    except subprocess.CalledProcessError as e:
        pytest.fail(f"CDK synthesis failed: {e}")
    except FileNotFoundError:
        pytest.skip("CDK CLI not available")


def test_deployment_script_validation():
    """Test that deployment script validates prerequisites correctly"""
    try:
        # Test the deployment script's validation
        result = subprocess.run([
            "python", "deploy.py", "synth", "--environment", "test"
        ], capture_output=True, text=True)
        
        # Should succeed if prerequisites are met, or fail gracefully
        assert result.returncode in [0, 1], "Deployment script should exit with 0 or 1"
        
        if result.returncode == 1:
            # Check that it provides helpful error messages
            assert any(keyword in result.stdout.lower() for keyword in 
                      ["error", "not installed", "not configured"]), \
                "Deployment script should provide helpful error messages"
        
    except FileNotFoundError:
        pytest.skip("Deployment script not available")


if __name__ == "__main__":
    # Run tests directly
    pytest.main([__file__, "-v"])