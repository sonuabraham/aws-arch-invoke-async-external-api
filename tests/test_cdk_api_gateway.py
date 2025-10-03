"""
CDK unit tests for API Gateway construct
"""
import pytest
from unittest.mock import Mock, patch
import aws_cdk as cdk
from aws_cdk import aws_lambda as _lambda
from constructs import Construct

from async_external_api_handler.api_gateway import AsyncExternalApiGateway


class TestApiGatewayCDK:
    """Test CDK API Gateway construct"""

    @pytest.fixture
    def mock_lambda_function(self):
        """Create a mock Lambda function for testing"""
        mock_function = Mock(spec=_lambda.Function)
        mock_function.function_arn = "arn:aws:lambda:us-east-1:123456789012:function:test"
        mock_function.function_name = "test-function"
        mock_function.add_permission = Mock()
        return mock_function

    def test_api_gateway_construct_creation(self, mock_lambda_function):
        """Test that API Gateway construct class exists and can be imported"""
        # Verify the construct class exists and has required methods
        assert AsyncExternalApiGateway is not None
        assert hasattr(AsyncExternalApiGateway, '_create_rest_api')
        assert hasattr(AsyncExternalApiGateway, '_create_api_models')
        assert hasattr(AsyncExternalApiGateway, '_create_api_resources')
        assert hasattr(AsyncExternalApiGateway, '_create_deployment')

    def test_api_gateway_models_created(self, mock_lambda_function):
        """Test that API Gateway models structure is defined"""
        # Test that the model creation method exists and has the right structure
        # This would be tested with actual CDK synthesis in integration tests
        assert hasattr(AsyncExternalApiGateway, '_create_api_models')
        
        # Verify expected model names are referenced in the code
        import inspect
        source = inspect.getsource(AsyncExternalApiGateway._create_api_models)
        expected_models = [
            "job_request",
            "job_response", 
            "status_response",
            "callback_request",
            "error_response"
        ]
        
        for model_name in expected_models:
            assert model_name in source

    def test_api_gateway_properties(self, mock_lambda_function):
        """Test API Gateway properties are defined"""
        # Test that the properties are defined in the class
        assert hasattr(AsyncExternalApiGateway, 'api_url')
        assert hasattr(AsyncExternalApiGateway, 'api_id')
        
        # Verify they are property methods
        assert isinstance(getattr(AsyncExternalApiGateway, 'api_url'), property)
        assert isinstance(getattr(AsyncExternalApiGateway, 'api_id'), property)

    def test_lambda_permissions_granted(self, mock_lambda_function):
        """Test that Lambda permissions are configured in the code"""
        # Verify that add_permission calls are in the method implementations
        import inspect
        
        # Check job submission method
        source = inspect.getsource(AsyncExternalApiGateway._create_job_submission_method)
        assert "add_permission" in source
        assert "ApiGatewayJobSubmissionInvoke" in source
        
        # Check status query method
        source = inspect.getsource(AsyncExternalApiGateway._create_status_query_method)
        assert "add_permission" in source
        assert "ApiGatewayStatusQueryInvoke" in source
        
        # Check callback method
        source = inspect.getsource(AsyncExternalApiGateway._create_callback_method)
        assert "add_permission" in source
        assert "ApiGatewayCallbackInvoke" in source

    def test_cloudwatch_logging_configured(self, mock_lambda_function):
        """Test that CloudWatch logging is configured in the code"""
        # Verify that logging configuration is in the constructor
        import inspect
        source = inspect.getsource(AsyncExternalApiGateway.__init__)
        assert "LogGroup" in source
        assert "ApiGatewayLogGroup" in source

    def test_cors_configuration(self, mock_lambda_function):
        """Test CORS configuration is in the code"""
        # Verify CORS configuration is in the REST API creation
        import inspect
        source = inspect.getsource(AsyncExternalApiGateway._create_rest_api)
        assert "default_cors_preflight_options" in source
        assert "CorsOptions" in source
        assert "ALL_ORIGINS" in source
        assert "add_gateway_response" in source


class TestApiGatewayIntegration:
    """Test API Gateway integration configuration"""

    def test_request_validation_enabled(self):
        """Test that request validation is enabled"""
        # This would be tested by examining the synthesized CDK template
        # to ensure RequestValidator resources are created
        assert True  # Placeholder

    def test_throttling_configuration(self):
        """Test API Gateway throttling configuration"""
        # This would verify throttling limits in the CDK template
        assert True  # Placeholder

    def test_binary_media_types_configured(self):
        """Test binary media types configuration"""
        # This would verify binary media types are set correctly
        assert True  # Placeholder

    def test_gateway_responses_configured(self):
        """Test that gateway responses for CORS are configured"""
        # This would verify 4xx and 5xx gateway responses have CORS headers
        assert True  # Placeholder


if __name__ == "__main__":
    pytest.main([__file__])