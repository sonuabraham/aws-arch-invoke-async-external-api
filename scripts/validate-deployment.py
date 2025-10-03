#!/usr/bin/env python3
"""
Deployment validation script for Async External API Handler
Performs comprehensive validation of deployed infrastructure
"""
import json
import sys
import time
import argparse
import requests
from typing import Dict, List, Optional, Any
import boto3
from botocore.exceptions import ClientError


class DeploymentValidator:
    """
    Validates deployment by testing all system components
    """
    
    def __init__(self, environment: str = "dev"):
        self.environment = environment
        self.stack_name = f"AsyncExternalApiStack-{environment}"
        
        # Initialize AWS clients
        self.session = boto3.Session()
        self.cf_client = self.session.client('cloudformation')
        self.lambda_client = self.session.client('lambda')
        self.apigateway_client = self.session.client('apigateway')
        self.dynamodb_client = self.session.client('dynamodb')
        self.sqs_client = self.session.client('sqs')
        self.stepfunctions_client = self.session.client('stepfunctions')
        
        # Get stack outputs
        self.stack_outputs = self._get_stack_outputs()
        
    def _get_stack_outputs(self) -> Dict[str, str]:
        """Get CloudFormation stack outputs"""
        try:
            response = self.cf_client.describe_stacks(StackName=self.stack_name)
            stack = response['Stacks'][0]
            
            outputs = {}
            for output in stack.get('Outputs', []):
                outputs[output['OutputKey']] = output['OutputValue']
            
            return outputs
        except ClientError as e:
            print(f"ERROR: Could not get stack outputs: {e}")
            sys.exit(1)
    
    def validate_infrastructure(self) -> Dict[str, Any]:
        """
        Validate infrastructure components
        
        Returns:
            Dict with validation results
        """
        print("Validating infrastructure components...")
        results = {}
        
        # Validate Lambda functions
        lambda_functions = [
            'request-handler',
            'queue-processor',
            'callback-handler',
            'status-query'
        ]
        
        for func_name in lambda_functions:
            full_name = f"AsyncExternalApiStack-{self.environment}-{func_name}"
            try:
                response = self.lambda_client.get_function(FunctionName=full_name)
                config = response['Configuration']
                
                results[f"lambda_{func_name.replace('-', '_')}"] = {
                    'exists': True,
                    'state': config['State'],
                    'runtime': config['Runtime'],
                    'healthy': config['State'] == 'Active'
                }
                print(f"✅ Lambda {func_name}: {config['State']}")
                
            except ClientError:
                results[f"lambda_{func_name.replace('-', '_')}"] = {
                    'exists': False,
                    'healthy': False
                }
                print(f"❌ Lambda {func_name}: Not found")
        
        # Validate DynamoDB table
        table_name = self.stack_outputs.get('DynamodbTableNameOutput')
        if table_name:
            try:
                response = self.dynamodb_client.describe_table(TableName=table_name)
                table_status = response['Table']['TableStatus']
                
                results['dynamodb_table'] = {
                    'exists': True,
                    'status': table_status,
                    'healthy': table_status == 'ACTIVE'
                }
                print(f"✅ DynamoDB table: {table_status}")
                
            except ClientError:
                results['dynamodb_table'] = {'exists': False, 'healthy': False}
                print("❌ DynamoDB table: Not found")
        
        # Validate SQS queue
        queue_url = self.stack_outputs.get('SqsQueueUrlOutput')
        if queue_url:
            try:
                self.sqs_client.get_queue_attributes(
                    QueueUrl=queue_url,
                    AttributeNames=['QueueArn']
                )
                
                results['sqs_queue'] = {'exists': True, 'healthy': True}
                print("✅ SQS queue: Active")
                
            except ClientError:
                results['sqs_queue'] = {'exists': False, 'healthy': False}
                print("❌ SQS queue: Not accessible")
        
        # Validate Step Functions state machine
        state_machine_arn = self.stack_outputs.get('StateMachineArnOutput')
        if state_machine_arn:
            try:
                response = self.stepfunctions_client.describe_state_machine(
                    stateMachineArn=state_machine_arn
                )
                status = response['status']
                
                results['step_functions'] = {
                    'exists': True,
                    'status': status,
                    'healthy': status == 'ACTIVE'
                }
                print(f"✅ Step Functions: {status}")
                
            except ClientError:
                results['step_functions'] = {'exists': False, 'healthy': False}
                print("❌ Step Functions: Not found")
        
        # Validate API Gateway
        api_url = self.stack_outputs.get('ApiGatewayUrlOutput')
        if api_url:
            try:
                api_id = api_url.split('//')[1].split('.')[0]
                response = self.apigateway_client.get_rest_api(restApiId=api_id)
                
                results['api_gateway'] = {
                    'exists': True,
                    'api_id': api_id,
                    'healthy': True
                }
                print(f"✅ API Gateway: {response['name']}")
                
            except ClientError:
                results['api_gateway'] = {'exists': False, 'healthy': False}
                print("❌ API Gateway: Not accessible")
        
        return results
    
    def validate_api_endpoints(self) -> Dict[str, Any]:
        """
        Validate API Gateway endpoints
        
        Returns:
            Dict with API validation results
        """
        print("\nValidating API endpoints...")
        results = {}
        
        api_url = self.stack_outputs.get('ApiGatewayUrlOutput')
        if not api_url:
            print("❌ API Gateway URL not found in stack outputs")
            return {'healthy': False, 'error': 'API URL not found'}
        
        base_url = api_url.rstrip('/')
        
        # Test job submission endpoint
        try:
            test_payload = {
                "externalApiUrl": "https://httpbin.org/delay/1",
                "payload": {"test": True},
                "callbackUrl": "https://httpbin.org/post",
                "timeoutSeconds": 300
            }
            
            response = requests.post(
                f"{base_url}/jobs",
                json=test_payload,
                timeout=30
            )
            
            if response.status_code == 200:
                job_data = response.json()
                job_id = job_data.get('jobId')
                
                results['job_submission'] = {
                    'healthy': True,
                    'status_code': response.status_code,
                    'job_id': job_id
                }
                print(f"✅ Job submission endpoint: Created job {job_id}")
                
                # Test job status endpoint
                if job_id:
                    time.sleep(2)  # Wait a moment for job to be stored
                    
                    status_response = requests.get(
                        f"{base_url}/jobs/{job_id}",
                        timeout=30
                    )
                    
                    if status_response.status_code == 200:
                        results['job_status'] = {
                            'healthy': True,
                            'status_code': status_response.status_code,
                            'job_data': status_response.json()
                        }
                        print("✅ Job status endpoint: Working")
                    else:
                        results['job_status'] = {
                            'healthy': False,
                            'status_code': status_response.status_code,
                            'error': status_response.text
                        }
                        print(f"❌ Job status endpoint: HTTP {status_response.status_code}")
                
            else:
                results['job_submission'] = {
                    'healthy': False,
                    'status_code': response.status_code,
                    'error': response.text
                }
                print(f"❌ Job submission endpoint: HTTP {response.status_code}")
                
        except requests.RequestException as e:
            results['job_submission'] = {
                'healthy': False,
                'error': str(e)
            }
            print(f"❌ Job submission endpoint: {e}")
        
        # Test callback endpoint
        try:
            callback_payload = {
                "jobId": "test-job-id",
                "status": "completed",
                "result": {"test": "result"}
            }
            
            callback_response = requests.post(
                f"{base_url}/callbacks",
                json=callback_payload,
                timeout=30
            )
            
            # Expect 404 or 400 for test job ID, but endpoint should be accessible
            if callback_response.status_code in [200, 400, 404]:
                results['callback_endpoint'] = {
                    'healthy': True,
                    'status_code': callback_response.status_code
                }
                print("✅ Callback endpoint: Accessible")
            else:
                results['callback_endpoint'] = {
                    'healthy': False,
                    'status_code': callback_response.status_code,
                    'error': callback_response.text
                }
                print(f"❌ Callback endpoint: HTTP {callback_response.status_code}")
                
        except requests.RequestException as e:
            results['callback_endpoint'] = {
                'healthy': False,
                'error': str(e)
            }
            print(f"❌ Callback endpoint: {e}")
        
        return results
    
    def validate_workflow(self) -> Dict[str, Any]:
        """
        Validate end-to-end workflow
        
        Returns:
            Dict with workflow validation results
        """
        print("\nValidating end-to-end workflow...")
        results = {}
        
        api_url = self.stack_outputs.get('ApiGatewayUrlOutput')
        if not api_url:
            return {'healthy': False, 'error': 'API URL not found'}
        
        base_url = api_url.rstrip('/')
        
        try:
            # Submit a test job
            test_payload = {
                "externalApiUrl": "https://httpbin.org/delay/2",
                "payload": {"validation_test": True, "timestamp": time.time()},
                "callbackUrl": f"{base_url}/callbacks",
                "timeoutSeconds": 300
            }
            
            print("Submitting test job...")
            response = requests.post(
                f"{base_url}/jobs",
                json=test_payload,
                timeout=30
            )
            
            if response.status_code != 200:
                return {
                    'healthy': False,
                    'error': f"Job submission failed: HTTP {response.status_code}"
                }
            
            job_data = response.json()
            job_id = job_data['jobId']
            print(f"Test job created: {job_id}")
            
            # Monitor job status
            max_wait_time = 60  # seconds
            start_time = time.time()
            
            while time.time() - start_time < max_wait_time:
                status_response = requests.get(
                    f"{base_url}/jobs/{job_id}",
                    timeout=30
                )
                
                if status_response.status_code == 200:
                    job_status = status_response.json()
                    current_status = job_status.get('status')
                    
                    print(f"Job status: {current_status}")
                    
                    if current_status in ['COMPLETED', 'FAILED']:
                        results = {
                            'healthy': current_status == 'COMPLETED',
                            'job_id': job_id,
                            'final_status': current_status,
                            'duration': time.time() - start_time
                        }
                        
                        if current_status == 'COMPLETED':
                            print(f"✅ Workflow validation successful in {results['duration']:.1f}s")
                        else:
                            print(f"❌ Workflow validation failed: Job status {current_status}")
                        
                        return results
                
                time.sleep(5)
            
            # Timeout
            results = {
                'healthy': False,
                'job_id': job_id,
                'error': 'Workflow validation timed out',
                'duration': max_wait_time
            }
            print(f"❌ Workflow validation timed out after {max_wait_time}s")
            
        except Exception as e:
            results = {
                'healthy': False,
                'error': str(e)
            }
            print(f"❌ Workflow validation failed: {e}")
        
        return results
    
    def validate_monitoring(self) -> Dict[str, Any]:
        """
        Validate monitoring and logging setup
        
        Returns:
            Dict with monitoring validation results
        """
        print("\nValidating monitoring setup...")
        results = {}
        
        # Check CloudWatch log groups
        logs_client = self.session.client('logs')
        
        expected_log_groups = [
            f"/aws/lambda/AsyncExternalApiStack-{self.environment}-request-handler",
            f"/aws/lambda/AsyncExternalApiStack-{self.environment}-queue-processor",
            f"/aws/lambda/AsyncExternalApiStack-{self.environment}-callback-handler",
            f"/aws/lambda/AsyncExternalApiStack-{self.environment}-status-query"
        ]
        
        log_groups_found = 0
        for log_group in expected_log_groups:
            try:
                logs_client.describe_log_groups(logGroupNamePrefix=log_group)
                log_groups_found += 1
                print(f"✅ Log group exists: {log_group}")
            except ClientError:
                print(f"❌ Log group missing: {log_group}")
        
        results['log_groups'] = {
            'expected': len(expected_log_groups),
            'found': log_groups_found,
            'healthy': log_groups_found == len(expected_log_groups)
        }
        
        # Check CloudWatch alarms
        cloudwatch_client = self.session.client('cloudwatch')
        
        try:
            alarms_response = cloudwatch_client.describe_alarms(
                AlarmNamePrefix=f'AsyncExternalApiStack-{self.environment}'
            )
            
            alarms_count = len(alarms_response['MetricAlarms'])
            results['alarms'] = {
                'count': alarms_count,
                'healthy': alarms_count > 0
            }
            
            if alarms_count > 0:
                print(f"✅ CloudWatch alarms configured: {alarms_count}")
            else:
                print("❌ No CloudWatch alarms found")
                
        except ClientError as e:
            results['alarms'] = {'healthy': False, 'error': str(e)}
            print(f"❌ Could not check CloudWatch alarms: {e}")
        
        return results
    
    def run_comprehensive_validation(self) -> Dict[str, Any]:
        """
        Run comprehensive deployment validation
        
        Returns:
            Dict with complete validation results
        """
        print(f"Running deployment validation for environment: {self.environment}")
        print(f"Stack name: {self.stack_name}")
        print("=" * 60)
        
        validation_results = {
            'environment': self.environment,
            'stack_name': self.stack_name,
            'timestamp': time.time(),
            'overall_healthy': True
        }
        
        # Validate infrastructure
        infra_results = self.validate_infrastructure()
        validation_results['infrastructure'] = infra_results
        
        # Check if any infrastructure component is unhealthy
        for component, status in infra_results.items():
            if not status.get('healthy', False):
                validation_results['overall_healthy'] = False
        
        # Validate API endpoints
        api_results = self.validate_api_endpoints()
        validation_results['api_endpoints'] = api_results
        
        # Check API health
        for endpoint, status in api_results.items():
            if not status.get('healthy', False):
                validation_results['overall_healthy'] = False
        
        # Validate end-to-end workflow
        workflow_results = self.validate_workflow()
        validation_results['workflow'] = workflow_results
        
        if not workflow_results.get('healthy', False):
            validation_results['overall_healthy'] = False
        
        # Validate monitoring
        monitoring_results = self.validate_monitoring()
        validation_results['monitoring'] = monitoring_results
        
        if not monitoring_results.get('log_groups', {}).get('healthy', False):
            validation_results['overall_healthy'] = False
        
        # Summary
        print("\n" + "=" * 60)
        if validation_results['overall_healthy']:
            print("✅ Deployment validation PASSED")
            print("All components are healthy and functional")
        else:
            print("❌ Deployment validation FAILED")
            print("Some components are not healthy or functional")
        
        return validation_results


def main():
    """
    Main validation entry point
    """
    parser = argparse.ArgumentParser(description="Validate Async External API Handler deployment")
    parser.add_argument("--environment", "-e", default="dev",
                       help="Environment name (default: dev)")
    parser.add_argument("--output", "-o", choices=["json", "text"], default="text",
                       help="Output format (default: text)")
    parser.add_argument("--component", "-c", 
                       choices=["infrastructure", "api", "workflow", "monitoring", "all"],
                       default="all",
                       help="Component to validate (default: all)")
    
    args = parser.parse_args()
    
    try:
        validator = DeploymentValidator(args.environment)
        
        if args.component == "all":
            results = validator.run_comprehensive_validation()
        elif args.component == "infrastructure":
            results = validator.validate_infrastructure()
        elif args.component == "api":
            results = validator.validate_api_endpoints()
        elif args.component == "workflow":
            results = validator.validate_workflow()
        elif args.component == "monitoring":
            results = validator.validate_monitoring()
        
        if args.output == "json":
            print(json.dumps(results, indent=2, default=str))
        
        # Exit with appropriate code
        if args.component == "all":
            sys.exit(0 if results.get('overall_healthy', False) else 1)
        else:
            # For individual components, check if any are healthy
            healthy = any(
                component.get('healthy', False) 
                for component in results.values() 
                if isinstance(component, dict)
            )
            sys.exit(0 if healthy else 1)
        
    except Exception as e:
        print(f"Validation failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()