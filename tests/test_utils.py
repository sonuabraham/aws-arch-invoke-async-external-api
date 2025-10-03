"""
Utility functions for integration testing.
Provides common testing helpers and assertions.
"""
import json
import time
import uuid
import statistics
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional, Callable
from unittest.mock import Mock
import boto3
from moto import mock_aws


class TestMetrics:
    """Collect and analyze test metrics"""
    
    def __init__(self):
        self.metrics = []
        self.start_time = None
        self.end_time = None
    
    def start_timing(self):
        """Start timing measurement"""
        self.start_time = time.time()
    
    def end_timing(self):
        """End timing measurement"""
        self.end_time = time.time()
        return self.get_duration()
    
    def get_duration(self) -> float:
        """Get duration in seconds"""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return 0.0
    
    def add_metric(self, name: str, value: Any, timestamp: Optional[float] = None):
        """Add a metric measurement"""
        self.metrics.append({
            'name': name,
            'value': value,
            'timestamp': timestamp or time.time()
        })
    
    def get_metrics_by_name(self, name: str) -> List[Any]:
        """Get all metrics with a specific name"""
        return [m['value'] for m in self.metrics if m['name'] == name]
    
    def calculate_statistics(self, name: str) -> Dict[str, float]:
        """Calculate statistics for a metric"""
        values = self.get_metrics_by_name(name)
        if not values:
            return {}
        
        numeric_values = [v for v in values if isinstance(v, (int, float))]
        if not numeric_values:
            return {'count': len(values)}
        
        return {
            'count': len(numeric_values),
            'min': min(numeric_values),
            'max': max(numeric_values),
            'mean': statistics.mean(numeric_values),
            'median': statistics.median(numeric_values),
            'stdev': statistics.stdev(numeric_values) if len(numeric_values) > 1 else 0.0
        }


class AWSTestEnvironment:
    """Manage AWS test environment setup and teardown"""
    
    def __init__(self, region='us-east-1'):
        self.region = region
        self.resources = {}
        self.mock_context = None
    
    def __enter__(self):
        """Context manager entry"""
        self.setup()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.teardown()
    
    def setup(self):
        """Setup mock AWS environment"""
        self.mock_context = mock_aws()
        self.mock_context.__enter__()
        
        # Create DynamoDB table
        dynamodb = boto3.resource('dynamodb', region_name=self.region)
        table = dynamodb.create_table(
            TableName='test-async-job-tokens',
            KeySchema=[{'AttributeName': 'job_id', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'job_id', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        
        # Create SQS resources
        sqs = boto3.client('sqs', region_name=self.region)
        
        # Dead letter queue
        dlq_url = sqs.create_queue(
            QueueName='test-async-dlq',
            Attributes={'MessageRetentionPeriod': '1209600'}
        )['QueueUrl']
        
        dlq_attrs = sqs.get_queue_attributes(
            QueueUrl=dlq_url,
            AttributeNames=['QueueArn']
        )
        dlq_arn = dlq_attrs['Attributes']['QueueArn']
        
        # Main queue
        queue_url = sqs.create_queue(
            QueueName='test-async-queue',
            Attributes={
                'VisibilityTimeoutSeconds': '300',
                'MessageRetentionPeriod': '1209600',
                'RedrivePolicy': json.dumps({
                    'deadLetterTargetArn': dlq_arn,
                    'maxReceiveCount': 3
                })
            }
        )['QueueUrl']
        
        # Step Functions
        sf_client = boto3.client('stepfunctions', region_name=self.region)
        
        self.resources = {
            'dynamodb_table': table,
            'sqs_queue_url': queue_url,
            'dlq_url': dlq_url,
            'sqs_client': sqs,
            'stepfunctions_client': sf_client,
            'dynamodb_resource': dynamodb
        }
    
    def teardown(self):
        """Teardown mock AWS environment"""
        if self.mock_context:
            self.mock_context.__exit__(None, None, None)
            self.mock_context = None
        self.resources.clear()
    
    def get_resource(self, name: str):
        """Get a specific AWS resource"""
        return self.resources.get(name)
    
    def create_test_job(self, job_id: Optional[str] = None, **kwargs) -> str:
        """Create a test job in DynamoDB"""
        if job_id is None:
            job_id = str(uuid.uuid4())
        
        job_data = {
            'job_id': job_id,
            'status': kwargs.get('status', 'PENDING'),
            'created_at': kwargs.get('created_at', datetime.now().isoformat()),
            'updated_at': kwargs.get('updated_at', datetime.now().isoformat()),
            **kwargs
        }
        
        table = self.resources['dynamodb_table']
        table.put_item(Item=job_data)
        
        return job_id


class TestAssertions:
    """Custom assertions for integration testing"""
    
    @staticmethod
    def assert_response_success(response: Dict, expected_status: int = 200):
        """Assert API response is successful"""
        assert 'statusCode' in response, "Response missing statusCode"
        assert response['statusCode'] == expected_status, \
            f"Expected status {expected_status}, got {response['statusCode']}"
        
        if response['statusCode'] == 200:
            assert 'body' in response, "Successful response missing body"
            body = json.loads(response['body']) if isinstance(response['body'], str) else response['body']
            assert 'data' in body or 'message' in body, "Response body missing data or message"
    
    @staticmethod
    def assert_job_created(response: Dict) -> str:
        """Assert job was created successfully and return job ID"""
        TestAssertions.assert_response_success(response, 200)
        
        body = json.loads(response['body']) if isinstance(response['body'], str) else response['body']
        assert 'data' in body, "Response missing data"
        assert 'job_id' in body['data'], "Response missing job_id"
        
        job_id = body['data']['job_id']
        assert job_id, "Job ID is empty"
        
        return job_id
    
    @staticmethod
    def assert_job_in_dynamodb(table, job_id: str, expected_status: Optional[str] = None):
        """Assert job exists in DynamoDB with expected status"""
        response = table.get_item(Key={'job_id': job_id})
        assert 'Item' in response, f"Job {job_id} not found in DynamoDB"
        
        job = response['Item']
        assert job['job_id'] == job_id, "Job ID mismatch"
        
        if expected_status:
            assert job.get('status') == expected_status, \
                f"Expected status {expected_status}, got {job.get('status')}"
    
    @staticmethod
    def assert_performance_metrics(metrics: TestMetrics, max_response_time: float = 10.0, 
                                 min_success_rate: float = 0.8):
        """Assert performance metrics meet requirements"""
        response_times = metrics.get_metrics_by_name('response_time')
        successes = metrics.get_metrics_by_name('success')
        
        if response_times:
            avg_response_time = statistics.mean(response_times)
            assert avg_response_time <= max_response_time, \
                f"Average response time {avg_response_time:.3f}s exceeds limit {max_response_time}s"
        
        if successes:
            success_rate = sum(successes) / len(successes)
            assert success_rate >= min_success_rate, \
                f"Success rate {success_rate:.2%} below minimum {min_success_rate:.2%}"
    
    @staticmethod
    def assert_error_handling(response: Dict, expected_error_status: int = 400):
        """Assert error is handled properly"""
        assert 'statusCode' in response, "Response missing statusCode"
        assert response['statusCode'] >= expected_error_status, \
            f"Expected error status >= {expected_error_status}, got {response['statusCode']}"
        
        if 'body' in response:
            body = json.loads(response['body']) if isinstance(response['body'], str) else response['body']
            # Error responses should have error information
            assert 'error' in body or 'message' in body, "Error response missing error information"


class MockLambdaContext:
    """Mock Lambda context for testing"""
    
    def __init__(self, function_name: str = 'test-function', 
                 aws_request_id: str = None, remaining_time_ms: int = 300000):
        self.function_name = function_name
        self.aws_request_id = aws_request_id or str(uuid.uuid4())
        self.log_group_name = f'/aws/lambda/{function_name}'
        self.log_stream_name = f'2024/01/01/[LATEST]{uuid.uuid4().hex}'
        self.memory_limit_in_mb = 128
        self.remaining_time_ms = remaining_time_ms
    
    def get_remaining_time_in_millis(self) -> int:
        """Get remaining execution time in milliseconds"""
        return self.remaining_time_ms


class TestDataGenerator:
    """Generate test data for various scenarios"""
    
    @staticmethod
    def generate_job_request(payload_size: str = 'small', **kwargs) -> Dict:
        """Generate a job request with specified payload size"""
        payloads = {
            'small': {'data': 'test', 'number': 42},
            'medium': {'data': 'test' * 100, 'array': list(range(100))},
            'large': {'data': 'x' * 10000, 'nested': {'deep': {'data': 'y' * 5000}}}
        }
        
        base_request = {
            'external_api_url': 'https://api.example.com/process',
            'payload': payloads.get(payload_size, payloads['small']),
            'callback_url': 'https://callback.example.com/webhook',
            'timeout_seconds': 3600,
            'metadata': {
                'test_type': 'generated',
                'payload_size': payload_size,
                'timestamp': datetime.now().isoformat()
            }
        }
        
        base_request.update(kwargs)
        return base_request
    
    @staticmethod
    def generate_api_gateway_event(method: str = 'POST', path: str = '/jobs', 
                                 body: Optional[Dict] = None, **kwargs) -> Dict:
        """Generate API Gateway event for testing"""
        event = {
            'httpMethod': method,
            'path': path,
            'headers': {'Content-Type': 'application/json'},
            'requestContext': {
                'requestId': str(uuid.uuid4()),
                'stage': 'test'
            }
        }
        
        if body:
            event['body'] = json.dumps(body)
        
        if 'pathParameters' in kwargs:
            event['pathParameters'] = kwargs['pathParameters']
        
        event.update(kwargs)
        return event
    
    @staticmethod
    def generate_sqs_event(messages: List[Dict]) -> Dict:
        """Generate SQS event for testing"""
        records = []
        
        for i, message in enumerate(messages):
            records.append({
                'messageId': f'test-message-{i}',
                'body': json.dumps(message),
                'attributes': {
                    'ApproximateReceiveCount': '1'
                },
                'eventSource': 'aws:sqs'
            })
        
        return {'Records': records}
    
    @staticmethod
    def generate_callback_payload(job_id: str, status: str = 'success', 
                                result: Optional[Dict] = None, 
                                error: Optional[str] = None) -> Dict:
        """Generate callback payload for testing"""
        payload = {
            'job_id': job_id,
            'status': status
        }
        
        if status == 'success' and result:
            payload['result'] = result
        elif status == 'failed' and error:
            payload['error'] = error
            payload['error_details'] = {
                'timestamp': datetime.now().isoformat(),
                'error_code': 'TEST_ERROR'
            }
        
        return payload


class TestReporter:
    """Generate test reports and summaries"""
    
    def __init__(self):
        self.test_results = []
        self.start_time = datetime.now()
    
    def add_test_result(self, test_name: str, success: bool, 
                       duration: float = 0.0, details: Optional[Dict] = None):
        """Add a test result"""
        self.test_results.append({
            'test_name': test_name,
            'success': success,
            'duration': duration,
            'details': details or {},
            'timestamp': datetime.now().isoformat()
        })
    
    def generate_summary(self) -> Dict:
        """Generate test summary"""
        total_tests = len(self.test_results)
        passed_tests = len([r for r in self.test_results if r['success']])
        failed_tests = total_tests - passed_tests
        
        total_duration = sum(r['duration'] for r in self.test_results)
        avg_duration = total_duration / total_tests if total_tests > 0 else 0.0
        
        return {
            'total_tests': total_tests,
            'passed_tests': passed_tests,
            'failed_tests': failed_tests,
            'success_rate': passed_tests / total_tests if total_tests > 0 else 0.0,
            'total_duration': total_duration,
            'average_duration': avg_duration,
            'start_time': self.start_time.isoformat(),
            'end_time': datetime.now().isoformat()
        }
    
    def print_summary(self):
        """Print test summary to console"""
        summary = self.generate_summary()
        
        print("\n" + "="*60)
        print("TEST SUMMARY")
        print("="*60)
        print(f"Total Tests: {summary['total_tests']}")
        print(f"Passed: {summary['passed_tests']}")
        print(f"Failed: {summary['failed_tests']}")
        print(f"Success Rate: {summary['success_rate']:.2%}")
        print(f"Total Duration: {summary['total_duration']:.3f}s")
        print(f"Average Duration: {summary['average_duration']:.3f}s")
        
        if summary['failed_tests'] > 0:
            print("\nFailed Tests:")
            for result in self.test_results:
                if not result['success']:
                    print(f"  ✗ {result['test_name']}")
                    if 'error' in result['details']:
                        print(f"    Error: {result['details']['error']}")
        
        print("="*60)


# Export utility classes
__all__ = [
    'TestMetrics', 'AWSTestEnvironment', 'TestAssertions', 
    'MockLambdaContext', 'TestDataGenerator', 'TestReporter'
]