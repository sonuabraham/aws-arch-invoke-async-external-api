"""
Configuration for comprehensive integration tests.
Centralizes test settings and parameters.
"""
import os
from dataclasses import dataclass
from typing import Dict, List, Optional


@dataclass
class TestConfiguration:
    """Configuration for integration tests"""
    
    # AWS Configuration
    aws_region: str = 'us-east-1'
    dynamodb_table_name: str = 'integration-test-table'
    sqs_queue_name: str = 'integration-test-queue'
    sqs_dlq_name: str = 'integration-test-dlq'
    
    # Mock Service Configuration
    mock_service_host: str = '127.0.0.1'
    primary_service_port: int = 5000
    slow_service_port: int = 5001
    failing_service_port: int = 5002
    
    # Test Timeouts
    default_timeout: int = 30
    callback_timeout: int = 10
    service_startup_timeout: int = 5
    
    # Load Test Configuration
    load_test_requests: int = 50
    concurrent_workers: int = 10
    sustained_load_duration: int = 10
    sustained_load_rps: int = 5
    
    # Error Test Configuration
    failure_rate_threshold: float = 0.8
    timeout_threshold: float = 30.0
    
    # Performance Thresholds
    max_response_time: float = 10.0
    min_success_rate: float = 0.7
    max_memory_growth_mb: float = 100.0
    
    # Test Data
    test_payloads: List[Dict] = None
    
    def __post_init__(self):
        """Initialize default test payloads"""
        if self.test_payloads is None:
            self.test_payloads = [
                {"data": "simple_test", "type": "basic"},
                {"data": "complex_test", "nested": {"value": 42, "array": [1, 2, 3]}},
                {"data": "large_payload", "content": "x" * 1000},
                {"data": "unicode_test", "content": "Hello 世界 🌍"},
                {"data": "special_chars", "content": "!@#$%^&*()_+-=[]{}|;':\",./<>?"}
            ]
    
    @classmethod
    def from_environment(cls) -> 'TestConfiguration':
        """Create configuration from environment variables"""
        return cls(
            aws_region=os.getenv('TEST_AWS_REGION', 'us-east-1'),
            dynamodb_table_name=os.getenv('TEST_DYNAMODB_TABLE', 'integration-test-table'),
            sqs_queue_name=os.getenv('TEST_SQS_QUEUE', 'integration-test-queue'),
            mock_service_host=os.getenv('TEST_MOCK_HOST', '127.0.0.1'),
            primary_service_port=int(os.getenv('TEST_PRIMARY_PORT', '5000')),
            slow_service_port=int(os.getenv('TEST_SLOW_PORT', '5001')),
            failing_service_port=int(os.getenv('TEST_FAILING_PORT', '5002')),
            default_timeout=int(os.getenv('TEST_DEFAULT_TIMEOUT', '30')),
            load_test_requests=int(os.getenv('TEST_LOAD_REQUESTS', '50')),
            concurrent_workers=int(os.getenv('TEST_CONCURRENT_WORKERS', '10')),
            max_response_time=float(os.getenv('TEST_MAX_RESPONSE_TIME', '10.0')),
            min_success_rate=float(os.getenv('TEST_MIN_SUCCESS_RATE', '0.7'))
        )
    
    def get_mock_service_urls(self) -> Dict[str, str]:
        """Get URLs for mock services"""
        return {
            'primary': f"http://{self.mock_service_host}:{self.primary_service_port}",
            'slow': f"http://{self.mock_service_host}:{self.slow_service_port}",
            'failing': f"http://{self.mock_service_host}:{self.failing_service_port}"
        }
    
    def get_environment_variables(self) -> Dict[str, str]:
        """Get environment variables for testing"""
        return {
            'DYNAMODB_TABLE_NAME': self.dynamodb_table_name,
            'SQS_QUEUE_URL': f"https://sqs.{self.aws_region}.amazonaws.com/123456789012/{self.sqs_queue_name}",
            'AWS_REGION': self.aws_region,
            'EXTERNAL_API_ENDPOINT': f"http://{self.mock_service_host}:{self.primary_service_port}/process",
            'CALLBACK_ENDPOINT': 'https://api.example.com/callbacks'
        }


# Default configuration instance
DEFAULT_CONFIG = TestConfiguration()


class TestScenarios:
    """Predefined test scenarios"""
    
    @staticmethod
    def get_success_scenarios() -> List[Dict]:
        """Get successful test scenarios"""
        return [
            {
                'name': 'Basic Success',
                'payload': {'data': 'success_test'},
                'expected_status': 202,
                'callback_expected': True
            },
            {
                'name': 'Large Payload Success',
                'payload': {'data': 'large_test', 'content': 'x' * 5000},
                'expected_status': 202,
                'callback_expected': True
            },
            {
                'name': 'Complex Data Success',
                'payload': {
                    'data': 'complex_test',
                    'nested': {'array': [1, 2, 3], 'object': {'key': 'value'}},
                    'metadata': {'timestamp': '2024-01-01T00:00:00Z'}
                },
                'expected_status': 202,
                'callback_expected': True
            }
        ]
    
    @staticmethod
    def get_error_scenarios() -> List[Dict]:
        """Get error test scenarios"""
        return [
            {
                'name': 'Connection Timeout',
                'url': 'http://192.0.2.1:9999/process',  # Non-routable IP
                'payload': {'data': 'timeout_test'},
                'expected_error': 'timeout'
            },
            {
                'name': 'HTTP 500 Error',
                'scenario': 'server_error',
                'payload': {'data': 'error_test'},
                'expected_status': 500
            },
            {
                'name': 'HTTP 429 Rate Limited',
                'scenario': 'rate_limited',
                'payload': {'data': 'rate_limit_test'},
                'expected_status': 429
            },
            {
                'name': 'Invalid Response Format',
                'scenario': 'invalid_response',
                'payload': {'data': 'invalid_test'},
                'expected_error': 'invalid_response'
            }
        ]
    
    @staticmethod
    def get_callback_scenarios() -> List[Dict]:
        """Get callback test scenarios"""
        return [
            {
                'name': 'Success Callback',
                'job_id': 'test-job-success',
                'status': 'success',
                'result': {'processed_data': 'test result'},
                'expected_sf_call': 'send_task_success'
            },
            {
                'name': 'Failure Callback',
                'job_id': 'test-job-failure',
                'status': 'failed',
                'error': 'Processing failed',
                'expected_sf_call': 'send_task_failure'
            },
            {
                'name': 'Malformed Callback',
                'payload': '{"invalid": "json"',
                'expected_status': 400
            },
            {
                'name': 'Missing Job ID',
                'payload': {'status': 'success'},
                'expected_status': 400
            }
        ]
    
    @staticmethod
    def get_load_test_scenarios() -> List[Dict]:
        """Get load test scenarios"""
        return [
            {
                'name': 'Burst Load',
                'type': 'burst',
                'requests': 50,
                'concurrent_workers': 10,
                'duration': None
            },
            {
                'name': 'Sustained Load',
                'type': 'sustained',
                'requests_per_second': 5,
                'duration': 10,
                'concurrent_workers': 5
            },
            {
                'name': 'Gradual Ramp Up',
                'type': 'ramp',
                'phases': [
                    {'rps': 1, 'duration': 3},
                    {'rps': 3, 'duration': 3},
                    {'rps': 5, 'duration': 3},
                    {'rps': 2, 'duration': 3}
                ]
            },
            {
                'name': 'Spike Recovery',
                'type': 'spike',
                'normal_rps': 2,
                'spike_requests': 30,
                'recovery_rps': 2
            }
        ]


# Export commonly used configurations
__all__ = ['TestConfiguration', 'DEFAULT_CONFIG', 'TestScenarios']