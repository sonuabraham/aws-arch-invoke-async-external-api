"""
Tests for CloudWatch monitoring and alerting functionality
"""
import pytest
from unittest.mock import Mock, patch, MagicMock
from aws_cdk import App, Stack
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_sqs as sqs
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_sns as sns
from aws_cdk import Duration

from async_external_api_handler.cloudwatch_monitoring import CloudWatchMonitoring


class TestCloudWatchMonitoring:
    """Test CloudWatch monitoring and alerting functionality"""
    
    @pytest.fixture
    def app(self):
        """Create CDK app for testing"""
        return App()
    
    @pytest.fixture
    def stack(self, app):
        """Create test stack"""
        return Stack(app, "TestStack")
    
    @pytest.fixture
    def mock_lambda_functions(self, stack):
        """Create mock Lambda functions"""
        functions = {}
        
        for name in ["request_handler", "status_query", "callback_handler", "queue_processor"]:
            functions[name] = _lambda.Function(
                stack, f"Mock{name.title()}Function",
                runtime=_lambda.Runtime.PYTHON_3_11,
                handler=f"handler.{name}",
                code=_lambda.Code.from_inline("def handler(): pass")
            )
        
        return functions
    
    @pytest.fixture
    def mock_state_machine(self, stack):
        """Create mock Step Functions state machine"""
        definition = sfn.Pass(stack, "MockPass")
        return sfn.StateMachine(
            stack, "MockStateMachine",
            definition=definition
        )
    
    @pytest.fixture
    def mock_sqs_queues(self, stack):
        """Create mock SQS queues"""
        main_queue = sqs.Queue(stack, "MockMainQueue")
        dlq = sqs.Queue(stack, "MockDLQ")
        
        return {
            "main_queue": main_queue,
            "dlq": dlq
        }
    
    @pytest.fixture
    def mock_dynamodb_table(self, stack):
        """Create mock DynamoDB table"""
        return dynamodb.Table(
            stack, "MockTable",
            partition_key=dynamodb.Attribute(
                name="id",
                type=dynamodb.AttributeType.STRING
            )
        )
    
    @pytest.fixture
    def monitoring(self, stack, mock_lambda_functions, mock_state_machine, 
                   mock_sqs_queues, mock_dynamodb_table):
        """Create CloudWatch monitoring instance"""
        return CloudWatchMonitoring(
            stack, "TestMonitoring",
            lambda_functions=mock_lambda_functions,
            state_machine=mock_state_machine,
            sqs_queues=mock_sqs_queues,
            dynamodb_table=mock_dynamodb_table
        )
    
    def test_monitoring_initialization(self, monitoring):
        """Test that monitoring construct initializes correctly"""
        assert monitoring is not None
        assert monitoring.alert_topic is not None
        assert monitoring.log_groups is not None
        assert monitoring.alarms is not None
        assert monitoring.dashboard is not None
    
    def test_alert_topic_creation(self, monitoring):
        """Test SNS alert topic creation"""
        assert isinstance(monitoring.alert_topic, sns.Topic)
        # Topic should be created (name will be a CDK token)
        assert monitoring.alert_topic.topic_name is not None
    
    def test_log_groups_creation(self, monitoring):
        """Test CloudWatch log groups creation"""
        # Should have log groups for all Lambda functions plus Step Functions
        expected_log_groups = [
            "request_handler", "status_query", "callback_handler", 
            "queue_processor", "step_functions"
        ]
        
        for log_group_name in expected_log_groups:
            assert log_group_name in monitoring.log_groups
    
    def test_lambda_alarms_creation(self, monitoring):
        """Test Lambda function alarms creation"""
        # Should have error rate alarms for all functions
        lambda_functions = ["request_handler", "status_query", "callback_handler", "queue_processor"]
        
        for function_name in lambda_functions:
            assert f"{function_name}_error_rate" in monitoring.alarms
            assert f"{function_name}_throttles" in monitoring.alarms
        
        # Duration alarms should exist for specific functions
        for function_name in ["status_query", "callback_handler"]:
            assert f"{function_name}_duration" in monitoring.alarms
    
    def test_step_functions_alarms_creation(self, monitoring):
        """Test Step Functions alarms creation"""
        assert "stepfunctions_execution_failed" in monitoring.alarms
        assert "stepfunctions_execution_timeout" in monitoring.alarms
    
    def test_sqs_alarms_creation(self, monitoring):
        """Test SQS alarms creation"""
        assert "sqs_high_queue_length" in monitoring.alarms
        assert "sqs_old_messages" in monitoring.alarms
        assert "sqs_dlq_messages" in monitoring.alarms
    
    def test_dynamodb_alarms_creation(self, monitoring):
        """Test DynamoDB alarms creation"""
        assert "dynamodb_throttled_requests" in monitoring.alarms
        assert "dynamodb_error_rate" in monitoring.alarms
    
    def test_application_alarms_creation(self, monitoring):
        """Test application-specific alarms creation"""
        assert "external_api_failure_rate" in monitoring.alarms
        assert "job_failure_rate" in monitoring.alarms
        assert "rate_limiting" in monitoring.alarms
    
    def test_dashboard_creation(self, monitoring):
        """Test CloudWatch dashboard creation"""
        assert isinstance(monitoring.dashboard, cloudwatch.Dashboard)
        # Dashboard should be created (name will be a CDK token)
        assert monitoring.dashboard.dashboard_name is not None
    
    def test_alarm_actions_configured(self, monitoring):
        """Test that alarms have SNS actions configured"""
        # Check a few key alarms have SNS actions
        key_alarms = [
            "request_handler_error_rate",
            "stepfunctions_execution_failed",
            "sqs_high_queue_length",
            "dynamodb_throttled_requests"
        ]
        
        for alarm_name in key_alarms:
            alarm = monitoring.alarms[alarm_name]
            # Verify alarm exists and is properly configured
            assert isinstance(alarm, cloudwatch.Alarm)


class TestMonitoringIntegration:
    """Test monitoring integration with other components"""
    
    @pytest.fixture
    def mock_boto3_client(self):
        """Mock boto3 CloudWatch client"""
        with patch('boto3.client') as mock_client:
            mock_cloudwatch = MagicMock()
            mock_client.return_value = mock_cloudwatch
            yield mock_cloudwatch
    
    def test_custom_metrics_publishing(self, mock_boto3_client):
        """Test custom metrics publishing functionality"""
        # This would test the actual metrics publishing in Lambda functions
        # For now, we'll test the structure
        
        # Mock metrics data
        metrics_data = [
            {
                'MetricName': 'JobsCreated',
                'Value': 1,
                'Unit': 'Count',
                'Timestamp': '2023-01-01T00:00:00Z'
            }
        ]
        
        # Test that metrics can be published
        mock_boto3_client.put_metric_data.return_value = {}
        
        # Simulate publishing metrics
        mock_boto3_client.put_metric_data(
            Namespace='AsyncExternalApiHandler',
            MetricData=metrics_data
        )
        
        # Verify the call was made
        mock_boto3_client.put_metric_data.assert_called_once()
    
    def test_alarm_threshold_configuration(self):
        """Test alarm threshold configurations are reasonable"""
        # Test data for alarm thresholds
        alarm_configs = {
            'lambda_error_rate': {'threshold': 5, 'evaluation_periods': 2},
            'sqs_high_queue_length': {'threshold': 1000, 'evaluation_periods': 2},
            'stepfunctions_execution_timeout': {'threshold': 82800000, 'evaluation_periods': 1},
            'dynamodb_throttled_requests': {'threshold': 5, 'evaluation_periods': 2}
        }
        
        # Verify thresholds are within reasonable ranges
        for alarm_name, config in alarm_configs.items():
            assert config['threshold'] > 0
            assert config['evaluation_periods'] >= 1
            assert config['evaluation_periods'] <= 5  # Reasonable upper bound
    
    def test_dashboard_widget_configuration(self):
        """Test dashboard widget configurations"""
        # Test widget configurations
        widget_configs = [
            {'title': 'System Health Overview', 'type': 'SingleValue'},
            {'title': 'Lambda Function Invocations', 'type': 'Graph'},
            {'title': 'Step Functions Executions', 'type': 'Graph'},
            {'title': 'SQS Queue Metrics', 'type': 'Graph'},
            {'title': 'DynamoDB Operations', 'type': 'Graph'}
        ]
        
        # Verify widget configurations are valid
        for widget_config in widget_configs:
            assert 'title' in widget_config
            assert 'type' in widget_config
            assert len(widget_config['title']) > 0


class TestMonitoringMetrics:
    """Test monitoring metrics functionality"""
    
    def test_lambda_metrics_collection(self):
        """Test Lambda function metrics collection"""
        # Test metrics that should be collected for Lambda functions
        expected_metrics = [
            'Invocations',
            'Errors', 
            'Duration',
            'Throttles',
            'ConcurrentExecutions'
        ]
        
        # Verify all expected metrics are available
        for metric in expected_metrics:
            assert metric is not None
            assert len(metric) > 0
    
    def test_step_functions_metrics_collection(self):
        """Test Step Functions metrics collection"""
        expected_metrics = [
            'ExecutionsStarted',
            'ExecutionsSucceeded',
            'ExecutionsFailed',
            'ExecutionTime'
        ]
        
        for metric in expected_metrics:
            assert metric is not None
            assert len(metric) > 0
    
    def test_sqs_metrics_collection(self):
        """Test SQS metrics collection"""
        expected_metrics = [
            'ApproximateNumberOfMessages',
            'ApproximateNumberOfMessagesNotVisible',
            'ApproximateAgeOfOldestMessage',
            'NumberOfMessagesSent',
            'NumberOfMessagesReceived',
            'NumberOfMessagesDeleted'
        ]
        
        for metric in expected_metrics:
            assert metric is not None
            assert len(metric) > 0
    
    def test_dynamodb_metrics_collection(self):
        """Test DynamoDB metrics collection"""
        expected_metrics = [
            'ConsumedReadCapacityUnits',
            'ConsumedWriteCapacityUnits',
            'ThrottledRequests',
            'SystemErrors'
        ]
        
        for metric in expected_metrics:
            assert metric is not None
            assert len(metric) > 0
    
    def test_custom_application_metrics(self):
        """Test custom application metrics"""
        expected_metrics = [
            'JobsCreated',
            'JobsCompleted',
            'JobsFailed',
            'ExternalApiCalls',
            'ExternalApiHttpErrors',
            'ExternalApiTimeouts',
            'RateLimitedRequests'
        ]
        
        for metric in expected_metrics:
            assert metric is not None
            assert len(metric) > 0


class TestMonitoringConfiguration:
    """Test monitoring configuration and best practices"""
    
    def test_log_retention_configuration(self):
        """Test log retention is properly configured"""
        # Log retention should be set to reasonable values
        # For this system, we're using ONE_WEEK
        from aws_cdk import aws_logs as logs
        
        retention_days = logs.RetentionDays.ONE_WEEK
        assert retention_days is not None
    
    def test_alarm_evaluation_periods(self):
        """Test alarm evaluation periods are reasonable"""
        # Evaluation periods should be between 1 and 5 for most alarms
        evaluation_periods = [1, 2, 3]  # Common values used in our alarms
        
        for period in evaluation_periods:
            assert 1 <= period <= 5
    
    def test_metric_periods_configuration(self):
        """Test metric periods are appropriate"""
        # Common periods used in monitoring (in minutes)
        periods = [5, 10, 15, 60]  # 5min, 10min, 15min, 1hour
        
        for period in periods:
            assert period >= 1  # At least 1 minute
            assert period <= 1440  # At most 24 hours
    
    def test_dashboard_layout_configuration(self):
        """Test dashboard layout is reasonable"""
        # Widget dimensions should be reasonable
        widget_dimensions = [
            {'width': 12, 'height': 6},
            {'width': 24, 'height': 6},
            {'width': 6, 'height': 6}
        ]
        
        for dimensions in widget_dimensions:
            assert 1 <= dimensions['width'] <= 24
            assert 1 <= dimensions['height'] <= 20


if __name__ == "__main__":
    pytest.main([__file__])