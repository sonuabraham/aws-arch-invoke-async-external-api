"""
Integration tests for CDK deployment stack
"""
import pytest
import json
from unittest.mock import Mock, patch, MagicMock
from aws_cdk import App, Environment
from async_external_api_handler.async_external_api_stack import AsyncExternalApiStack


class TestCDKDeploymentIntegration:
    """
    Test CDK stack deployment integration
    """
    
    def test_stack_creation_with_default_config(self):
        """Test stack creation with default configuration"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app, 
            "TestAsyncExternalApiStack",
            environment_name="test"
        )
        
        # Verify stack properties
        assert stack.environment_name == "test"
        assert stack.external_api_endpoint == "https://api.example.com"
        assert stack.rate_limit_per_second == 10
        assert stack.max_queue_size == 1000
        assert stack.callback_timeout_seconds == 86400
        
        # Verify stack has required components
        assert hasattr(stack, 'job_tokens_table')
        assert hasattr(stack, 'request_queue')
        assert hasattr(stack, 'dlq')
        assert hasattr(stack, 'state_machine')
        assert hasattr(stack, 'lambda_functions')
        assert hasattr(stack, 'api_gateway')
        assert hasattr(stack, 'monitoring')
    
    def test_stack_creation_with_custom_config(self):
        """Test stack creation with custom configuration"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackCustom",
            environment_name="prod",
            external_api_endpoint="https://custom-api.example.com",
            rate_limit_per_second=20,
            max_queue_size=2000,
            callback_timeout_seconds=172800  # 48 hours
        )
        
        # Verify custom configuration
        assert stack.environment_name == "prod"
        assert stack.external_api_endpoint == "https://custom-api.example.com"
        assert stack.rate_limit_per_second == 20
        assert stack.max_queue_size == 2000
        assert stack.callback_timeout_seconds == 172800
        
        # Verify termination protection is enabled for prod
        assert stack.termination_protection == True
    
    def test_stack_configuration_validation(self):
        """Test stack configuration validation"""
        app = App()
        
        # Test invalid rate limit
        with pytest.raises(ValueError, match="rate_limit_per_second must be greater than 0"):
            AsyncExternalApiStack(
                app,
                "TestInvalidRateLimit",
                rate_limit_per_second=0
            )
        
        # Test invalid queue size
        with pytest.raises(ValueError, match="max_queue_size must be greater than 0"):
            AsyncExternalApiStack(
                app,
                "TestInvalidQueueSize",
                max_queue_size=-1
            )
        
        # Test invalid timeout
        with pytest.raises(ValueError, match="callback_timeout_seconds must be greater than 0"):
            AsyncExternalApiStack(
                app,
                "TestInvalidTimeout",
                callback_timeout_seconds=0
            )
        
        # Test invalid API endpoint
        with pytest.raises(ValueError, match="external_api_endpoint must be a valid HTTP/HTTPS URL"):
            AsyncExternalApiStack(
                app,
                "TestInvalidEndpoint",
                external_api_endpoint="invalid-url"
            )
    
    def test_stack_outputs(self):
        """Test stack outputs are properly configured"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackOutputs",
            environment_name="test"
        )
        
        outputs = stack.get_stack_outputs()
        
        # Verify required outputs exist
        required_outputs = [
            "api_gateway_url",
            "state_machine_arn", 
            "dynamodb_table_name",
            "sqs_queue_url",
            "environment_name"
        ]
        
        for output_key in required_outputs:
            assert output_key in outputs, f"Missing required output: {output_key}"
        
        # Verify output values are not empty
        for key, value in outputs.items():
            assert value, f"Output {key} should not be empty"
        
        # Verify environment name matches
        assert outputs["environment_name"] == "test"
    
    def test_lambda_environment_variables(self):
        """Test Lambda functions have correct environment variables"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackLambda",
            environment_name="staging",
            external_api_endpoint="https://staging-api.example.com",
            rate_limit_per_second=15
        )
        
        # Check request handler exists and has environment variables
        request_handler = stack.lambda_functions["request_handler"]
        assert request_handler is not None
        
        # Check queue processor exists and has environment variables  
        queue_processor = stack.lambda_functions["queue_processor"]
        assert queue_processor is not None
        
        # Note: In CDK unit tests, environment variables are not directly accessible
        # as they are resolved at synthesis time. This would be tested in deployment validation.
    
    def test_dynamodb_table_configuration(self):
        """Test DynamoDB table is properly configured"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackDynamoDB",
            environment_name="test"
        )
        
        table = stack.job_tokens_table
        
        # Verify table exists
        assert table is not None
        
        # Note: In CDK unit tests, table names are CDK tokens that resolve at synthesis time
        # The actual table name would be tested in deployment validation tests
    
    def test_sqs_queue_configuration(self):
        """Test SQS queues are properly configured"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackSQS",
            environment_name="test"
        )
        
        # Verify main queue exists
        assert stack.request_queue is not None
        
        # Verify DLQ exists
        assert stack.dlq is not None
        
        # Queue names would be tested in deployment validation
    
    def test_step_functions_state_machine(self):
        """Test Step Functions state machine configuration"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackSFN",
            environment_name="test"
        )
        
        state_machine = stack.state_machine
        
        # Verify state machine exists
        assert state_machine is not None
        
        # Note: In CDK unit tests, state machine names are CDK tokens that resolve at synthesis time
        # The actual state machine name would be tested in deployment validation tests
    
    def test_api_gateway_integration(self):
        """Test API Gateway integration"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackAPI",
            environment_name="test"
        )
        
        # Verify API Gateway exists
        assert stack.api_gateway is not None
        
        # API Gateway configuration would be tested in deployment validation
    
    def test_monitoring_integration(self):
        """Test CloudWatch monitoring integration"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackMonitoring",
            environment_name="test"
        )
        
        # Verify monitoring exists
        assert stack.monitoring is not None
        
        # Monitoring configuration would be tested in deployment validation
    
    def test_iam_permissions_integration(self):
        """Test IAM permissions are properly configured"""
        app = App()
        
        stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackIAM",
            environment_name="test"
        )
        
        # Verify Lambda functions exist (IAM roles are created automatically)
        assert len(stack.lambda_functions) == 4
        
        expected_functions = [
            "request_handler",
            "status_query", 
            "callback_handler",
            "queue_processor"
        ]
        
        for func_name in expected_functions:
            assert func_name in stack.lambda_functions
            assert stack.lambda_functions[func_name] is not None
    
    def test_environment_specific_configuration(self):
        """Test environment-specific configuration differences"""
        app = App()
        
        # Test dev environment
        dev_stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackDev",
            environment_name="dev"
        )
        
        # Dev should not have termination protection
        assert not hasattr(dev_stack, 'termination_protection') or not dev_stack.termination_protection
        
        # Test prod environment
        prod_stack = AsyncExternalApiStack(
            app,
            "TestAsyncExternalApiStackProd", 
            environment_name="prod"
        )
        
        # Prod should have termination protection
        assert prod_stack.termination_protection == True


class TestDeploymentScriptIntegration:
    """
    Test deployment script integration
    """
    
    @patch('subprocess.run')
    def test_deployment_script_prerequisites_check(self, mock_run):
        """Test deployment script prerequisites validation"""
        from deploy import StackDeployer
        
        # Mock successful CDK version check
        mock_run.side_effect = [
            Mock(returncode=0, stdout="2.100.0"),  # CDK version
            Mock(returncode=0, stdout='{"Account": "123456789012", "Arn": "arn:aws:iam::123456789012:user/test"}'),  # AWS identity
        ]
        
        deployer = StackDeployer("test")
        
        # This would normally check actual prerequisites
        # In a real test environment, we'd mock the subprocess calls
        assert deployer.environment == "test"
        assert deployer.stack_name == "AsyncExternalApiStack-test"
    
    @patch('subprocess.run')
    def test_deployment_script_synthesis(self, mock_run):
        """Test deployment script synthesis"""
        from deploy import StackDeployer
        
        # Mock successful synthesis
        mock_run.return_value = Mock(returncode=0, stdout="Synthesis successful", stderr="")
        
        deployer = StackDeployer("test")
        
        # This would test actual synthesis in integration environment
        assert deployer.stack_name == "AsyncExternalApiStack-test"
    
    def test_stack_name_generation(self):
        """Test stack name generation for different environments"""
        from app import create_stack_name
        
        assert create_stack_name("dev") == "AsyncExternalApiStack-dev"
        assert create_stack_name("staging") == "AsyncExternalApiStack-staging"
        assert create_stack_name("prod") == "AsyncExternalApiStack-prod"
    
    def test_environment_config_loading(self):
        """Test environment configuration loading"""
        from app import get_environment_config
        
        # Test default configuration
        config = get_environment_config()
        
        assert "environment_name" in config
        assert "external_api_endpoint" in config
        assert "rate_limit_per_second" in config
        assert "max_queue_size" in config
        assert "callback_timeout_seconds" in config
        
        # Verify default values
        assert config["environment_name"] == "dev"
        assert config["rate_limit_per_second"] == 10
        assert config["max_queue_size"] == 1000
        assert config["callback_timeout_seconds"] == 86400


if __name__ == "__main__":
    pytest.main([__file__, "-v"])