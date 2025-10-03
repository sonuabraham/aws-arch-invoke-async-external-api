#!/usr/bin/env python3
"""
Simple test runner for error handling functionality
"""
import sys
import traceback
from datetime import datetime, timezone

# Add the project root to the path
sys.path.insert(0, '.')

def test_error_classification():
    """Test error classification functionality"""
    print("Testing error classification...")
    
    try:
        from async_external_api_handler.error_handling import ErrorClassifier, ErrorType, ErrorSeverity
        
        # Test HTTP error classification
        error_context = ErrorClassifier.classify_http_error(500, "Internal Server Error")
        assert error_context.error_type == ErrorType.SERVICE_UNAVAILABLE
        assert error_context.severity == ErrorSeverity.HIGH
        print("✓ HTTP error classification works")
        
        # Test exception classification
        timeout_error = TimeoutError("Request timed out")
        error_context = ErrorClassifier.classify_exception(timeout_error)
        assert error_context.error_type == ErrorType.TIMEOUT
        assert error_context.severity == ErrorSeverity.MEDIUM
        print("✓ Exception classification works")
        
        return True
    except Exception as e:
        print(f"✗ Error classification test failed: {e}")
        traceback.print_exc()
        return False

def test_retry_logic():
    """Test retry logic with exponential backoff"""
    print("Testing retry logic...")
    
    try:
        from async_external_api_handler.error_handling import RetryConfig, RetryHandler, ErrorType
        
        # Test retry configuration
        config = RetryConfig(max_attempts=3, base_delay=1.0, backoff_multiplier=2.0, jitter=False)
        
        # Test delay calculation
        assert config.calculate_delay(1) == 1.0
        assert config.calculate_delay(2) == 2.0
        assert config.calculate_delay(3) == 4.0
        print("✓ Exponential backoff calculation works")
        
        # Test retry decision logic
        assert config.should_retry(ErrorType.TRANSIENT, 1) == True
        assert config.should_retry(ErrorType.TRANSIENT, 3) == False
        assert config.should_retry(ErrorType.VALIDATION, 1) == False
        print("✓ Retry decision logic works")
        
        return True
    except Exception as e:
        print(f"✗ Retry logic test failed: {e}")
        traceback.print_exc()
        return False

def test_circuit_breaker():
    """Test circuit breaker functionality"""
    print("Testing circuit breaker...")
    
    try:
        from async_external_api_handler.queue_processor import CircuitBreaker, CircuitBreakerOpenError
        
        # Test circuit breaker
        circuit_breaker = CircuitBreaker(failure_threshold=3, recovery_timeout=60)
        
        def failing_function():
            raise Exception("API call failed")
        
        def success_function():
            return "success"
        
        # Should start in CLOSED state
        assert circuit_breaker.state == 'CLOSED'
        print("✓ Circuit breaker starts in CLOSED state")
        
        # Fail multiple times to open circuit
        for i in range(3):
            try:
                circuit_breaker.call(failing_function)
            except Exception:
                pass
        
        # Circuit should be open now
        assert circuit_breaker.state == 'OPEN'
        print("✓ Circuit breaker opens after failures")
        
        # Further calls should be rejected
        try:
            circuit_breaker.call(failing_function)
            assert False, "Should have raised CircuitBreakerOpenError"
        except CircuitBreakerOpenError:
            print("✓ Circuit breaker rejects calls when open")
        
        return True
    except Exception as e:
        print(f"✗ Circuit breaker test failed: {e}")
        traceback.print_exc()
        return False

def test_error_notification():
    """Test error notification system"""
    print("Testing error notification...")
    
    try:
        from async_external_api_handler.error_handling import (
            ErrorNotificationSystem, ErrorContext, ErrorType, ErrorSeverity
        )
        
        # Test notification system without SNS
        notification_system = ErrorNotificationSystem()
        
        # Create test error context
        error_context = ErrorContext(
            error_type=ErrorType.SERVICE_UNAVAILABLE,
            severity=ErrorSeverity.HIGH,
            message="Test error",
            details={"test": "data"},
            job_id="test-job-123",
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        # Test notification creation
        notification = notification_system._create_notification_message(error_context)
        assert notification["alert_type"] == "AsyncExternalApiHandler Error"
        assert notification["severity"] == "high"
        assert notification["job_id"] == "test-job-123"
        print("✓ Error notification message creation works")
        
        # Test notification sending (should not fail without SNS)
        result = notification_system.send_error_notification(error_context)
        assert result == True
        print("✓ Error notification sending works")
        
        return True
    except Exception as e:
        print(f"✗ Error notification test failed: {e}")
        traceback.print_exc()
        return False

def test_error_recovery():
    """Test error recovery system"""
    print("Testing error recovery...")
    
    try:
        from async_external_api_handler.error_handling import (
            ErrorRecoverySystem, ErrorContext, ErrorType, ErrorSeverity
        )
        
        # Test recovery system initialization (without AWS resources)
        recovery_system = ErrorRecoverySystem(
            dynamodb_table_name='test-table',
            sqs_queue_url='test-queue-url',
            region_name='us-east-1'
        )
        
        # Test recovery strategy selection
        error_context = ErrorContext(
            error_type=ErrorType.TRANSIENT,
            severity=ErrorSeverity.MEDIUM,
            message="Connection timeout",
            details={},
            job_id="test-job",
            component="TestComponent",
            timestamp=datetime.now(timezone.utc)
        )
        
        # Check that recovery strategies are properly mapped
        assert ErrorType.TRANSIENT in recovery_system.recovery_strategies
        assert ErrorType.RATE_LIMIT in recovery_system.recovery_strategies
        assert ErrorType.VALIDATION in recovery_system.recovery_strategies
        print("✓ Error recovery strategies are properly configured")
        
        return True
    except Exception as e:
        print(f"✗ Error recovery test failed: {e}")
        traceback.print_exc()
        return False

def main():
    """Run all error handling tests"""
    print("Running comprehensive error handling tests...\n")
    
    tests = [
        test_error_classification,
        test_retry_logic,
        test_circuit_breaker,
        test_error_notification,
        test_error_recovery
    ]
    
    passed = 0
    failed = 0
    
    for test in tests:
        try:
            if test():
                passed += 1
            else:
                failed += 1
        except Exception as e:
            print(f"✗ Test {test.__name__} failed with exception: {e}")
            failed += 1
        print()
    
    print(f"Test Results: {passed} passed, {failed} failed")
    
    if failed == 0:
        print("🎉 All error handling tests passed!")
        return 0
    else:
        print("❌ Some error handling tests failed")
        return 1

if __name__ == "__main__":
    sys.exit(main())