"""
Load testing scenarios for system scalability testing.
Tests various load patterns and system behavior under stress.
"""
import json
import time
import uuid
import statistics
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from unittest.mock import Mock, patch
import pytest
import boto3
from moto import mock_aws
import requests_mock


class LoadTestScenarios:
    """Load testing scenarios for the async external API handler"""
    
    def __init__(self):
        self.results = []
        self.errors = []
    
    def setup_aws_environment(self):
        """Setup mock AWS environment for load testing"""
        with mock_aws():
            # Create DynamoDB table
            dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
            table = dynamodb.create_table(
                TableName='load-test-table',
                KeySchema=[{'AttributeName': 'job_id', 'KeyType': 'HASH'}],
                AttributeDefinitions=[{'AttributeName': 'job_id', 'AttributeType': 'S'}],
                BillingMode='PAY_PER_REQUEST'
            )
            
            # Create SQS queue
            sqs = boto3.client('sqs', region_name='us-east-1')
            queue_url = sqs.create_queue(
                QueueName='load-test-queue',
                Attributes={
                    'VisibilityTimeoutSeconds': '300',
                    'MessageRetentionPeriod': '1209600'
                }
            )['QueueUrl']
            
            return table, queue_url
    
    def submit_single_job(self, job_index, delay=0):
        """Submit a single job request"""
        if delay > 0:
            time.sleep(delay)
        
        start_time = time.time()
        
        try:
            job_request = {
                "external_api_url": "https://api.example.com/process",
                "payload": {
                    "data": f"load_test_job_{job_index}",
                    "index": job_index,
                    "timestamp": datetime.now().isoformat()
                },
                "callback_url": "https://callback.example.com/webhook",
                "timeout_seconds": 3600,
                "metadata": {
                    "test_type": "load_test",
                    "job_index": job_index,
                    "batch_id": "load_test_batch_1"
                }
            }
            
            submit_event = {
                "httpMethod": "POST",
                "path": "/jobs",
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps(job_request),
                "requestContext": {
                    "requestId": f"load-test-{job_index}",
                    "stage": "test"
                }
            }
            
            context = Mock()
            context.aws_request_id = f"load-test-{job_index}"
            
            from async_external_api_handler.request_handler import lambda_handler as submit_handler
            
            with patch('uuid.uuid4', return_value=Mock(hex=f'load-job-{job_index}')):
                response = submit_handler(submit_event, context)
            
            end_time = time.time()
            response_time = end_time - start_time
            
            result = {
                'job_index': job_index,
                'response_time': response_time,
                'status_code': response["statusCode"],
                'success': response["statusCode"] == 200,
                'timestamp': datetime.now().isoformat()
            }
            
            if response["statusCode"] == 200:
                body = json.loads(response["body"])
                result['job_id'] = body.get("data", {}).get("job_id")
            
            return result
            
        except Exception as e:
            end_time = time.time()
            response_time = end_time - start_time
            
            error_result = {
                'job_index': job_index,
                'response_time': response_time,
                'status_code': 500,
                'success': False,
                'error': str(e),
                'timestamp': datetime.now().isoformat()
            }
            
            return error_result


class TestLoadScenarios:
    """Test various load scenarios"""
    
    @pytest.fixture
    def load_tester(self):
        """Fixture for load testing utility"""
        return LoadTestScenarios()
    
    @pytest.fixture
    def environment_setup(self, monkeypatch):
        """Setup environment for load testing"""
        monkeypatch.setenv("DYNAMODB_TABLE_NAME", "load-test-table")
        monkeypatch.setenv("SQS_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/load-test-queue")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
    
    def test_burst_load_scenario(self, load_tester, environment_setup):
        """Test system behavior under sudden burst of requests"""
        
        load_tester.setup_aws_environment()
        
        # Simulate burst load - many requests at once
        num_requests = 50
        max_workers = 10
        
        start_time = time.time()
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                executor.submit(load_tester.submit_single_job, i)
                for i in range(num_requests)
            ]
            
            results = []
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=30)
                    results.append(result)
                except Exception as e:
                    results.append({
                        'success': False,
                        'error': str(e),
                        'response_time': 30.0
                    })
        
        end_time = time.time()
        total_time = end_time - start_time
        
        # Analyze results
        successful_requests = [r for r in results if r.get('success', False)]
        failed_requests = [r for r in results if not r.get('success', False)]
        
        success_rate = len(successful_requests) / len(results)
        avg_response_time = statistics.mean([r['response_time'] for r in results])
        
        # Assertions for burst load
        assert success_rate >= 0.7, f"Success rate {success_rate} below threshold"
        assert avg_response_time < 10.0, f"Average response time {avg_response_time}s too high"
        assert total_time < 60.0, f"Total processing time {total_time}s too high"
        
        print(f"Burst Load Results:")
        print(f"  Total requests: {len(results)}")
        print(f"  Successful: {len(successful_requests)}")
        print(f"  Failed: {len(failed_requests)}")
        print(f"  Success rate: {success_rate:.2%}")
        print(f"  Average response time: {avg_response_time:.3f}s")
        print(f"  Total time: {total_time:.3f}s")
    
    def test_sustained_load_scenario(self, load_tester, environment_setup):
        """Test system behavior under sustained load over time"""
        
        load_tester.setup_aws_environment()
        
        # Simulate sustained load - steady rate over time
        requests_per_second = 5
        duration_seconds = 10  # Reduced for test environment
        total_requests = requests_per_second * duration_seconds
        
        results = []
        start_time = time.time()
        
        for i in range(total_requests):
            # Calculate delay to maintain steady rate
            expected_time = start_time + (i / requests_per_second)
            current_time = time.time()
            delay = max(0, expected_time - current_time)
            
            result = load_tester.submit_single_job(i, delay)
            results.append(result)
        
        end_time = time.time()
        actual_duration = end_time - start_time
        
        # Analyze sustained load results
        successful_requests = [r for r in results if r.get('success', False)]
        response_times = [r['response_time'] for r in results]
        
        success_rate = len(successful_requests) / len(results)
        avg_response_time = statistics.mean(response_times)
        p95_response_time = statistics.quantiles(response_times, n=20)[18]  # 95th percentile
        
        # Assertions for sustained load
        assert success_rate >= 0.8, f"Success rate {success_rate} below threshold"
        assert avg_response_time < 5.0, f"Average response time {avg_response_time}s too high"
        assert p95_response_time < 10.0, f"95th percentile response time {p95_response_time}s too high"
        
        print(f"Sustained Load Results:")
        print(f"  Duration: {actual_duration:.1f}s")
        print(f"  Total requests: {len(results)}")
        print(f"  Success rate: {success_rate:.2%}")
        print(f"  Average response time: {avg_response_time:.3f}s")
        print(f"  95th percentile response time: {p95_response_time:.3f}s")
    
    def test_gradual_ramp_up_scenario(self, load_tester, environment_setup):
        """Test system behavior with gradually increasing load"""
        
        load_tester.setup_aws_environment()
        
        # Simulate gradual ramp-up
        phases = [
            {'rps': 1, 'duration': 3},  # Start slow
            {'rps': 3, 'duration': 3},  # Increase
            {'rps': 5, 'duration': 3},  # Peak load
            {'rps': 2, 'duration': 3}   # Ramp down
        ]
        
        all_results = []
        phase_results = []
        
        for phase_idx, phase in enumerate(phases):
            phase_start = time.time()
            requests_in_phase = phase['rps'] * phase['duration']
            
            phase_data = []
            
            for i in range(requests_in_phase):
                # Calculate timing for this phase
                expected_time = phase_start + (i / phase['rps'])
                current_time = time.time()
                delay = max(0, expected_time - current_time)
                
                job_index = len(all_results) + i
                result = load_tester.submit_single_job(job_index, delay)
                result['phase'] = phase_idx
                result['phase_rps'] = phase['rps']
                
                phase_data.append(result)
                all_results.append(result)
            
            phase_results.append({
                'phase': phase_idx,
                'rps': phase['rps'],
                'results': phase_data,
                'success_rate': len([r for r in phase_data if r.get('success', False)]) / len(phase_data),
                'avg_response_time': statistics.mean([r['response_time'] for r in phase_data])
            })
        
        # Analyze ramp-up results
        overall_success_rate = len([r for r in all_results if r.get('success', False)]) / len(all_results)
        
        # Verify system handles ramp-up well
        assert overall_success_rate >= 0.75, f"Overall success rate {overall_success_rate} too low"
        
        # Verify each phase performs reasonably
        for phase_result in phase_results:
            assert phase_result['success_rate'] >= 0.7, f"Phase {phase_result['phase']} success rate too low"
            assert phase_result['avg_response_time'] < 8.0, f"Phase {phase_result['phase']} response time too high"
        
        print(f"Gradual Ramp-up Results:")
        for phase_result in phase_results:
            print(f"  Phase {phase_result['phase']} ({phase_result['rps']} RPS): "
                  f"Success {phase_result['success_rate']:.2%}, "
                  f"Avg RT {phase_result['avg_response_time']:.3f}s")
    
    def test_spike_recovery_scenario(self, load_tester, environment_setup):
        """Test system recovery after traffic spikes"""
        
        load_tester.setup_aws_environment()
        
        # Normal load phase
        normal_results = []
        for i in range(10):
            result = load_tester.submit_single_job(i, 0.2)  # 5 RPS
            normal_results.append(result)
        
        # Spike phase - sudden increase
        spike_results = []
        with ThreadPoolExecutor(max_workers=20) as executor:
            futures = [
                executor.submit(load_tester.submit_single_job, i + 100)
                for i in range(30)  # Sudden spike
            ]
            
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=15)
                    spike_results.append(result)
                except Exception as e:
                    spike_results.append({
                        'success': False,
                        'error': str(e),
                        'response_time': 15.0
                    })
        
        # Recovery phase - back to normal
        recovery_results = []
        for i in range(10):
            result = load_tester.submit_single_job(i + 200, 0.2)  # Back to 5 RPS
            recovery_results.append(result)
        
        # Analyze spike recovery
        normal_success = len([r for r in normal_results if r.get('success', False)]) / len(normal_results)
        spike_success = len([r for r in spike_results if r.get('success', False)]) / len(spike_results)
        recovery_success = len([r for r in recovery_results if r.get('success', False)]) / len(recovery_results)
        
        # System should recover after spike
        assert normal_success >= 0.8, "Normal operation success rate too low"
        assert recovery_success >= 0.7, "Recovery success rate too low"
        
        # Spike may have lower success rate, but should be reasonable
        assert spike_success >= 0.5, "Spike handling success rate too low"
        
        print(f"Spike Recovery Results:")
        print(f"  Normal phase success: {normal_success:.2%}")
        print(f"  Spike phase success: {spike_success:.2%}")
        print(f"  Recovery phase success: {recovery_success:.2%}")
    
    def test_queue_processing_load(self, load_tester, environment_setup):
        """Test queue processing under load"""
        
        load_tester.setup_aws_environment()
        
        # Create multiple SQS messages for batch processing
        messages = []
        for i in range(20):
            job_request = {
                "external_api_url": "https://api.example.com/process",
                "payload": {"data": f"queue_load_test_{i}"},
                "callback_url": "https://callback.example.com/webhook"
            }
            
            messages.append({
                "messageId": f"queue-load-msg-{i}",
                "body": json.dumps({
                    "job_id": f"queue-load-job-{i}",
                    "request": job_request
                }),
                "attributes": {"ApproximateReceiveCount": "1"},
                "eventSource": "aws:sqs"
            })
        
        # Process messages in batches
        batch_size = 5
        batch_results = []
        
        for batch_start in range(0, len(messages), batch_size):
            batch_messages = messages[batch_start:batch_start + batch_size]
            sqs_event = {"Records": batch_messages}
            
            context = Mock()
            context.aws_request_id = f"queue-batch-{batch_start // batch_size}"
            
            start_time = time.time()
            
            try:
                from async_external_api_handler.queue_processor import lambda_handler as queue_handler
                
                # Mock external API responses
                with requests_mock.Mocker() as m:
                    m.post(
                        "https://api.example.com/process",
                        json={"job_id": "external-job", "status": "accepted"},
                        status_code=202
                    )
                    
                    response = queue_handler(sqs_event, context)
                
                end_time = time.time()
                processing_time = end_time - start_time
                
                batch_results.append({
                    'batch_size': len(batch_messages),
                    'processing_time': processing_time,
                    'success': True
                })
                
            except Exception as e:
                end_time = time.time()
                processing_time = end_time - start_time
                
                batch_results.append({
                    'batch_size': len(batch_messages),
                    'processing_time': processing_time,
                    'success': False,
                    'error': str(e)
                })
        
        # Analyze queue processing results
        successful_batches = [r for r in batch_results if r.get('success', False)]
        avg_processing_time = statistics.mean([r['processing_time'] for r in batch_results])
        
        success_rate = len(successful_batches) / len(batch_results)
        
        assert success_rate >= 0.8, f"Queue processing success rate {success_rate} too low"
        assert avg_processing_time < 30.0, f"Average processing time {avg_processing_time}s too high"
        
        print(f"Queue Processing Load Results:")
        print(f"  Total batches: {len(batch_results)}")
        print(f"  Success rate: {success_rate:.2%}")
        print(f"  Average processing time: {avg_processing_time:.3f}s")
    
    def test_memory_and_resource_usage(self, load_tester, environment_setup):
        """Test memory and resource usage under load"""
        
        load_tester.setup_aws_environment()
        
        # Monitor resource usage during load test
        import psutil
        import gc
        
        # Baseline measurements
        gc.collect()
        initial_memory = psutil.Process().memory_info().rss / 1024 / 1024  # MB
        
        # Run load test while monitoring resources
        results = []
        memory_samples = []
        
        for i in range(50):
            # Submit job
            result = load_tester.submit_single_job(i)
            results.append(result)
            
            # Sample memory usage every 10 requests
            if i % 10 == 0:
                current_memory = psutil.Process().memory_info().rss / 1024 / 1024
                memory_samples.append(current_memory)
        
        # Final measurements
        gc.collect()
        final_memory = psutil.Process().memory_info().rss / 1024 / 1024
        
        # Analyze resource usage
        max_memory = max(memory_samples) if memory_samples else final_memory
        memory_growth = final_memory - initial_memory
        
        success_rate = len([r for r in results if r.get('success', False)]) / len(results)
        
        # Verify reasonable resource usage
        assert success_rate >= 0.7, "Success rate degraded under load"
        assert memory_growth < 100, f"Memory growth {memory_growth}MB too high"  # Allow some growth
        assert max_memory < initial_memory + 200, f"Peak memory usage {max_memory}MB too high"
        
        print(f"Resource Usage Results:")
        print(f"  Initial memory: {initial_memory:.1f}MB")
        print(f"  Final memory: {final_memory:.1f}MB")
        print(f"  Peak memory: {max_memory:.1f}MB")
        print(f"  Memory growth: {memory_growth:.1f}MB")
        print(f"  Success rate: {success_rate:.2%}")


if __name__ == "__main__":
    # Run with: python -m pytest tests/test_load_scenarios.py -v -s
    pytest.main([__file__, "-v", "-s"])