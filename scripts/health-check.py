#!/usr/bin/env python3
"""
Health check script for Async External API Handler
Validates deployment and performs comprehensive system checks
"""
import json
import sys
import time
import argparse
import subprocess
from typing import Dict, List, Optional, Any
import boto3
from botocore.exceptions import ClientError, NoCredentialsError


class HealthChecker:
    """
    Comprehensive health checker for the deployed stack
    """
    
    def __init__(self, environment: str = "dev"):
        self.environment = environment
        self.stack_name = f"AsyncExternalApiStack-{environment}"
        self.region = None
        self.account_id = None
        
        # Initialize AWS clients
        try:
            self.session = boto3.Session()
            self.cf_client = self.session.client('cloudformation')
            self.lambda_client = self.session.client('lambda')
            self.apigateway_client = self.session.client('apigateway')
            self.dynamodb_client = self.session.client('dynamodb')
            self.sqs_client = self.session.client('sqs')
            self.stepfunctions_client = self.session.client('stepfunctions')
            self.cloudwatch_client = self.session.client('cloudwatch')
            
            # Get account info
            sts_client = self.session.client('sts')
            identity = sts_client.get_caller_identity()
            self.account_id = identity['Account']
            self.region = self.session.region_name
            
        except NoCredentialsError:
            print("ERROR: AWS credentials not configured")
            sys.exit(1)
    
    def check_stack_status(self) -> Dict[str, Any]:
        """
        Check CloudFormation stack status
        
        Returns:
            Dict with stack status information
        """
        try:
            response = self.cf_client.describe_stacks(StackName=self.stack_name)
            stack = response['Stacks'][0]
            
            return {
                'exists': True,
                'status': stack['StackStatus'],
                'healthy': stack['StackStatus'] in ['CREATE_COMPLETE', 'UPDATE_COMPLETE'],
                'outputs': {output['OutputKey']: output['OutputValue'] 
                           for output in stack.get('Outputs', [])}
            }
        except ClientError as e:
            if 'does not exist' in str(e):
                return {'exists': False, 'healthy': False}
            raise
    
    def check_lambda_functions(self, stack_outputs: Dict[str, str]) -> Dict[str, Any]:
        """
        Check Lambda function health
        
        Args:
            stack_outputs: Stack outputs containing function names
            
        Returns:
            Dict with Lambda function status
        """
        results = {}
        
        # Expected Lambda functions
        expected_functions = [
            'request-handler',
            'queue-processor', 
            'callback-handler',
            'status-query'
        ]
        
        for func_name in expected_functions:
            try:
                # Construct full function name
                full_name = f"AsyncExternalApiStack-{self.environment}-{func_name}"
                
                # Get function configuration
                response = self.lambda_client.get_function(FunctionName=full_name)
                config = response['Configuration']
                
                # Test function invocation with a simple test
                test_payload = json.dumps({'test': True})
                invoke_response = self.lambda_client.invoke(
                    FunctionName=full_name,
                    InvocationType='RequestResponse',
                    Payload=test_payload
                )
                
                results[func_name] = {
                    'exists': True,
                    'state': config['State'],
                    'runtime': config['Runtime'],
                    'timeout': config['Timeout'],
                    'memory': config['MemorySize'],
                    'last_modified': config['LastModified'],
                    'invocation_successful': invoke_response['StatusCode'] == 200,
                    'healthy': config['State'] == 'Active'
                }
                
            except ClientError as e:
                results[func_name] = {
                    'exists': False,
                    'healthy': False,
                    'error': str(e)
                }
        
        return results
    
    def check_api_gateway(self, stack_outputs: Dict[str, str]) -> Dict[str, Any]:
        """
        Check API Gateway health
        
        Args:
            stack_outputs: Stack outputs containing API Gateway URL
            
        Returns:
            Dict with API Gateway status
        """
        api_url = stack_outputs.get('ApiGatewayUrlOutput')
        if not api_url:
            return {'exists': False, 'healthy': False, 'error': 'API Gateway URL not found in outputs'}
        
        try:
            # Extract API ID from URL
            api_id = api_url.split('//')[1].split('.')[0]
            
            # Get API Gateway details
            response = self.apigateway_client.get_rest_api(restApiId=api_id)
            
            # Get resources to check endpoints
            resources_response = self.apigateway_client.get_resources(restApiId=api_id)
            
            endpoints = []
            for resource in resources_response['items']:
                if resource.get('resourceMethods'):
                    for method in resource['resourceMethods'].keys():
                        endpoints.append(f"{method} {resource['path']}")
            
            return {
                'exists': True,
                'healthy': True,
                'api_id': api_id,
                'name': response['name'],
                'created_date': response['createdDate'].isoformat(),
                'url': api_url,
                'endpoints': endpoints
            }
            
        except ClientError as e:
            return {
                'exists': False,
                'healthy': False,
                'error': str(e)
            }
    
    def check_dynamodb_table(self, stack_outputs: Dict[str, str]) -> Dict[str, Any]:
        """
        Check DynamoDB table health
        
        Args:
            stack_outputs: Stack outputs containing table name
            
        Returns:
            Dict with DynamoDB table status
        """
        table_name = stack_outputs.get('DynamodbTableNameOutput')
        if not table_name:
            return {'exists': False, 'healthy': False, 'error': 'DynamoDB table name not found in outputs'}
        
        try:
            response = self.dynamodb_client.describe_table(TableName=table_name)
            table = response['Table']
            
            return {
                'exists': True,
                'healthy': table['TableStatus'] == 'ACTIVE',
                'status': table['TableStatus'],
                'item_count': table['ItemCount'],
                'size_bytes': table['TableSizeBytes'],
                'billing_mode': table['BillingModeSummary']['BillingMode'],
                'created_date': table['CreationDateTime'].isoformat()
            }
            
        except ClientError as e:
            return {
                'exists': False,
                'healthy': False,
                'error': str(e)
            }
    
    def check_sqs_queue(self, stack_outputs: Dict[str, str]) -> Dict[str, Any]:
        """
        Check SQS queue health
        
        Args:
            stack_outputs: Stack outputs containing queue URL
            
        Returns:
            Dict with SQS queue status
        """
        queue_url = stack_outputs.get('SqsQueueUrlOutput')
        if not queue_url:
            return {'exists': False, 'healthy': False, 'error': 'SQS queue URL not found in outputs'}
        
        try:
            # Get queue attributes
            response = self.sqs_client.get_queue_attributes(
                QueueUrl=queue_url,
                AttributeNames=['All']
            )
            
            attributes = response['Attributes']
            
            return {
                'exists': True,
                'healthy': True,
                'url': queue_url,
                'messages_available': int(attributes.get('ApproximateNumberOfMessages', 0)),
                'messages_in_flight': int(attributes.get('ApproximateNumberOfMessagesNotVisible', 0)),
                'visibility_timeout': int(attributes.get('VisibilityTimeout', 0)),
                'message_retention_period': int(attributes.get('MessageRetentionPeriod', 0)),
                'created_timestamp': attributes.get('CreatedTimestamp')
            }
            
        except ClientError as e:
            return {
                'exists': False,
                'healthy': False,
                'error': str(e)
            }
    
    def check_step_functions(self, stack_outputs: Dict[str, str]) -> Dict[str, Any]:
        """
        Check Step Functions state machine health
        
        Args:
            stack_outputs: Stack outputs containing state machine ARN
            
        Returns:
            Dict with Step Functions status
        """
        state_machine_arn = stack_outputs.get('StateMachineArnOutput')
        if not state_machine_arn:
            return {'exists': False, 'healthy': False, 'error': 'State machine ARN not found in outputs'}
        
        try:
            # Get state machine details
            response = self.stepfunctions_client.describe_state_machine(
                stateMachineArn=state_machine_arn
            )
            
            # Get recent executions
            executions_response = self.stepfunctions_client.list_executions(
                stateMachineArn=state_machine_arn,
                maxResults=10
            )
            
            recent_executions = []
            for execution in executions_response['executions']:
                recent_executions.append({
                    'name': execution['name'],
                    'status': execution['status'],
                    'start_date': execution['startDate'].isoformat()
                })
            
            return {
                'exists': True,
                'healthy': response['status'] == 'ACTIVE',
                'status': response['status'],
                'name': response['name'],
                'created_date': response['creationDate'].isoformat(),
                'recent_executions': recent_executions
            }
            
        except ClientError as e:
            return {
                'exists': False,
                'healthy': False,
                'error': str(e)
            }
    
    def check_cloudwatch_resources(self) -> Dict[str, Any]:
        """
        Check CloudWatch monitoring resources
        
        Returns:
            Dict with CloudWatch status
        """
        try:
            # Check for log groups
            log_groups = []
            paginator = self.cloudwatch_client.get_paginator('describe_log_groups')
            
            for page in paginator.paginate():
                for log_group in page['logGroups']:
                    if f'AsyncExternalApiStack-{self.environment}' in log_group['logGroupName']:
                        log_groups.append({
                            'name': log_group['logGroupName'],
                            'creation_time': log_group['creationTime'],
                            'retention_days': log_group.get('retentionInDays', 'Never expire')
                        })
            
            # Check for alarms
            alarms_response = self.cloudwatch_client.describe_alarms(
                AlarmNamePrefix=f'AsyncExternalApiStack-{self.environment}'
            )
            
            alarms = []
            for alarm in alarms_response['MetricAlarms']:
                alarms.append({
                    'name': alarm['AlarmName'],
                    'state': alarm['StateValue'],
                    'reason': alarm['StateReason']
                })
            
            return {
                'healthy': True,
                'log_groups': log_groups,
                'alarms': alarms,
                'log_groups_count': len(log_groups),
                'alarms_count': len(alarms)
            }
            
        except ClientError as e:
            return {
                'healthy': False,
                'error': str(e)
            }
    
    def run_comprehensive_check(self) -> Dict[str, Any]:
        """
        Run comprehensive health check
        
        Returns:
            Dict with complete health check results
        """
        print(f"Running health check for environment: {self.environment}")
        print(f"Stack name: {self.stack_name}")
        print(f"Region: {self.region}")
        print(f"Account: {self.account_id}")
        print("-" * 60)
        
        results = {
            'environment': self.environment,
            'stack_name': self.stack_name,
            'region': self.region,
            'account_id': self.account_id,
            'timestamp': time.time(),
            'overall_healthy': True
        }
        
        # Check stack status
        print("Checking CloudFormation stack...")
        stack_status = self.check_stack_status()
        results['stack'] = stack_status
        
        if not stack_status['exists']:
            print("❌ Stack does not exist")
            results['overall_healthy'] = False
            return results
        
        if not stack_status['healthy']:
            print(f"❌ Stack is not healthy: {stack_status['status']}")
            results['overall_healthy'] = False
            return results
        
        print(f"✅ Stack status: {stack_status['status']}")
        
        stack_outputs = stack_status['outputs']
        
        # Check Lambda functions
        print("\nChecking Lambda functions...")
        lambda_results = self.check_lambda_functions(stack_outputs)
        results['lambda_functions'] = lambda_results
        
        for func_name, func_status in lambda_results.items():
            if func_status['healthy']:
                print(f"✅ {func_name}: {func_status['state']}")
            else:
                print(f"❌ {func_name}: {func_status.get('error', 'Unhealthy')}")
                results['overall_healthy'] = False
        
        # Check API Gateway
        print("\nChecking API Gateway...")
        api_results = self.check_api_gateway(stack_outputs)
        results['api_gateway'] = api_results
        
        if api_results['healthy']:
            print(f"✅ API Gateway: {api_results['name']}")
            print(f"   URL: {api_results['url']}")
            print(f"   Endpoints: {len(api_results['endpoints'])}")
        else:
            print(f"❌ API Gateway: {api_results.get('error', 'Unhealthy')}")
            results['overall_healthy'] = False
        
        # Check DynamoDB
        print("\nChecking DynamoDB table...")
        dynamodb_results = self.check_dynamodb_table(stack_outputs)
        results['dynamodb'] = dynamodb_results
        
        if dynamodb_results['healthy']:
            print(f"✅ DynamoDB: {dynamodb_results['status']}")
            print(f"   Items: {dynamodb_results['item_count']}")
        else:
            print(f"❌ DynamoDB: {dynamodb_results.get('error', 'Unhealthy')}")
            results['overall_healthy'] = False
        
        # Check SQS
        print("\nChecking SQS queue...")
        sqs_results = self.check_sqs_queue(stack_outputs)
        results['sqs'] = sqs_results
        
        if sqs_results['healthy']:
            print(f"✅ SQS Queue: Active")
            print(f"   Messages available: {sqs_results['messages_available']}")
            print(f"   Messages in flight: {sqs_results['messages_in_flight']}")
        else:
            print(f"❌ SQS Queue: {sqs_results.get('error', 'Unhealthy')}")
            results['overall_healthy'] = False
        
        # Check Step Functions
        print("\nChecking Step Functions...")
        stepfunctions_results = self.check_step_functions(stack_outputs)
        results['step_functions'] = stepfunctions_results
        
        if stepfunctions_results['healthy']:
            print(f"✅ Step Functions: {stepfunctions_results['status']}")
            print(f"   Recent executions: {len(stepfunctions_results['recent_executions'])}")
        else:
            print(f"❌ Step Functions: {stepfunctions_results.get('error', 'Unhealthy')}")
            results['overall_healthy'] = False
        
        # Check CloudWatch
        print("\nChecking CloudWatch resources...")
        cloudwatch_results = self.check_cloudwatch_resources()
        results['cloudwatch'] = cloudwatch_results
        
        if cloudwatch_results['healthy']:
            print(f"✅ CloudWatch: Active")
            print(f"   Log groups: {cloudwatch_results['log_groups_count']}")
            print(f"   Alarms: {cloudwatch_results['alarms_count']}")
        else:
            print(f"❌ CloudWatch: {cloudwatch_results.get('error', 'Unhealthy')}")
            results['overall_healthy'] = False
        
        # Summary
        print("\n" + "=" * 60)
        if results['overall_healthy']:
            print("✅ Overall system health: HEALTHY")
        else:
            print("❌ Overall system health: UNHEALTHY")
        
        return results


def main():
    """
    Main health check entry point
    """
    parser = argparse.ArgumentParser(description="Health check for Async External API Handler")
    parser.add_argument("--environment", "-e", default="dev",
                       help="Environment name (default: dev)")
    parser.add_argument("--output", "-o", choices=["json", "text"], default="text",
                       help="Output format (default: text)")
    parser.add_argument("--verbose", "-v", action="store_true",
                       help="Verbose output")
    
    args = parser.parse_args()
    
    try:
        checker = HealthChecker(args.environment)
        results = checker.run_comprehensive_check()
        
        if args.output == "json":
            print(json.dumps(results, indent=2, default=str))
        
        # Exit with appropriate code
        sys.exit(0 if results['overall_healthy'] else 1)
        
    except Exception as e:
        print(f"Health check failed: {e}")
        if args.verbose:
            import traceback
            traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()