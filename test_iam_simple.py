#!/usr/bin/env python3
"""
Simple test script to validate IAM roles and security policies implementation
"""

import sys
import os

# Add the project root to the path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def test_iam_roles_import():
    """Test that IAM roles module can be imported"""
    try:
        from async_external_api_handler.iam_roles import IAMRolesAndPolicies
        print("✓ IAMRolesAndPolicies class imported successfully")
        return True
    except ImportError as e:
        print(f"✗ Failed to import IAMRolesAndPolicies: {e}")
        return False

def test_policy_summary():
    """Test policy summary functionality"""
    try:
        from async_external_api_handler.iam_roles import IAMRolesAndPolicies
        
        # Create a mock IAM construct to test policy summary
        class MockConstruct:
            def __init__(self, *args, **kwargs):
                pass
        
        class MockTable:
            def __init__(self):
                self.table_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/test"
        
        class MockQueue:
            def __init__(self):
                self.queue_arn = "arn:aws:sqs:us-east-1:123456789012:test-queue"
        
        # Create IAM construct with mock resources
        iam_construct = IAMRolesAndPolicies(
            MockConstruct(),
            "TestIAMRoles",
            dynamodb_table=MockTable(),
            sqs_queue=MockQueue(),
            dlq=MockQueue()
        )
        
        # Test policy summary
        policy_summary = iam_construct.get_policy_summary()
        
        expected_roles = ["request_handler", "queue_processor", "callback_handler", "status_query", "step_functions"]
        
        print("\n--- Policy Summary Validation ---")
        for role_name in expected_roles:
            if role_name in policy_summary:
                permissions = policy_summary[role_name]
                print(f"✓ {role_name}: {len(permissions)} service permissions")
                for service, actions in permissions.items():
                    print(f"  - {service}: {actions}")
            else:
                print(f"✗ {role_name}: Missing from policy summary")
                return False
        
        return True
        
    except Exception as e:
        print(f"✗ Policy summary test failed: {e}")
        return False

def test_security_validation():
    """Test security validation functionality"""
    try:
        from async_external_api_handler.iam_roles import IAMRolesAndPolicies
        
        # Create mock resources
        class MockConstruct:
            def __init__(self, *args, **kwargs):
                pass
        
        class MockTable:
            def __init__(self):
                self.table_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/test"
        
        class MockQueue:
            def __init__(self):
                self.queue_arn = "arn:aws:sqs:us-east-1:123456789012:test-queue"
        
        # Create IAM construct
        iam_construct = IAMRolesAndPolicies(
            MockConstruct(),
            "TestIAMRoles",
            dynamodb_table=MockTable(),
            sqs_queue=MockQueue(),
            dlq=MockQueue()
        )
        
        print("\n--- Security Validation Tests ---")
        
        # Test least privilege validation
        warnings = iam_construct.validate_least_privilege()
        print(f"✓ Least privilege validation: {len(warnings)} warnings")
        
        # Test security best practices
        best_practices = iam_construct.validate_security_best_practices()
        print(f"✓ Security best practices: {len(best_practices)} categories validated")
        
        for category, results in best_practices.items():
            print(f"  - {category}: {len(results)} checks")
        
        # Test policy effectiveness
        effectiveness = iam_construct.validate_iam_policy_effectiveness()
        print(f"✓ Policy effectiveness: {len(effectiveness)} roles validated")
        
        for role_name, capabilities in effectiveness.items():
            if isinstance(capabilities, dict):
                effective_capabilities = sum(1 for cap, is_effective in capabilities.items() if is_effective)
                total_capabilities = len(capabilities)
                print(f"  - {role_name}: {effective_capabilities}/{total_capabilities} capabilities effective")
        
        # Test cross-service security
        cross_service = iam_construct.validate_cross_service_security()
        print(f"✓ Cross-service security: {len(cross_service)} categories validated")
        
        # Test security report generation
        security_report = iam_construct.generate_security_report()
        compliance_status = security_report["summary"]["compliance_status"]
        recommendations_count = len(security_report["recommendations"])
        
        print(f"✓ Security report generated")
        print(f"  - Compliance status: {compliance_status}")
        print(f"  - Recommendations: {recommendations_count}")
        
        return True
        
    except Exception as e:
        print(f"✗ Security validation test failed: {e}")
        return False

def test_role_separation():
    """Test role separation of concerns"""
    try:
        from async_external_api_handler.iam_roles import IAMRolesAndPolicies
        
        # Create mock resources
        class MockConstruct:
            def __init__(self, *args, **kwargs):
                pass
        
        class MockTable:
            def __init__(self):
                self.table_arn = "arn:aws:dynamodb:us-east-1:123456789012:table/test"
        
        class MockQueue:
            def __init__(self):
                self.queue_arn = "arn:aws:sqs:us-east-1:123456789012:test-queue"
        
        # Create IAM construct
        iam_construct = IAMRolesAndPolicies(
            MockConstruct(),
            "TestIAMRoles",
            dynamodb_table=MockTable(),
            sqs_queue=MockQueue(),
            dlq=MockQueue()
        )
        
        policy_summary = iam_construct.get_policy_summary()
        
        print("\n--- Role Separation Validation ---")
        
        # Test status query is read-only
        status_query_permissions = policy_summary.get("status_query", {})
        if "dynamodb" in status_query_permissions:
            dynamodb_actions = status_query_permissions["dynamodb"]
            write_actions = ["PutItem", "UpdateItem", "DeleteItem"]
            has_write_actions = any(action in dynamodb_actions for action in write_actions)
            
            if not has_write_actions:
                print("✓ Status query role is properly read-only")
            else:
                print("✗ Status query role has write permissions")
                return False
        
        # Test request handler doesn't process queues
        request_handler_permissions = policy_summary.get("request_handler", {})
        if "sqs" in request_handler_permissions:
            sqs_actions = request_handler_permissions["sqs"]
            process_actions = ["ReceiveMessage", "DeleteMessage"]
            has_process_actions = any(action in sqs_actions for action in process_actions)
            
            if not has_process_actions:
                print("✓ Request handler doesn't process SQS messages")
            else:
                print("✗ Request handler has SQS processing permissions")
                return False
        
        # Test callback handler can complete workflows
        callback_handler_permissions = policy_summary.get("callback_handler", {})
        if "states" in callback_handler_permissions:
            states_actions = callback_handler_permissions["states"]
            completion_actions = ["SendTaskSuccess", "SendTaskFailure"]
            has_completion_actions = any(action in states_actions for action in completion_actions)
            
            if has_completion_actions:
                print("✓ Callback handler can complete Step Functions workflows")
            else:
                print("✗ Callback handler missing Step Functions completion permissions")
                return False
        
        return True
        
    except Exception as e:
        print(f"✗ Role separation test failed: {e}")
        return False

def main():
    """Run all IAM validation tests"""
    print("=== IAM Roles and Security Policies Validation ===\n")
    
    tests = [
        ("IAM Roles Import", test_iam_roles_import),
        ("Policy Summary", test_policy_summary),
        ("Security Validation", test_security_validation),
        ("Role Separation", test_role_separation)
    ]
    
    passed = 0
    total = len(tests)
    
    for test_name, test_func in tests:
        print(f"\n--- Running {test_name} Test ---")
        try:
            if test_func():
                print(f"✓ {test_name} test PASSED")
                passed += 1
            else:
                print(f"✗ {test_name} test FAILED")
        except Exception as e:
            print(f"✗ {test_name} test ERROR: {e}")
    
    print(f"\n=== Test Results ===")
    print(f"Passed: {passed}/{total}")
    print(f"Success Rate: {(passed/total)*100:.1f}%")
    
    if passed == total:
        print("🎉 All IAM security tests passed!")
        return 0
    else:
        print("❌ Some IAM security tests failed")
        return 1

if __name__ == "__main__":
    sys.exit(main())