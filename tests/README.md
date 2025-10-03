# Comprehensive Integration Tests

This directory contains comprehensive integration tests for the async external API handler system.

## Test Files

### Core Integration Tests

1. **`test_integration_simple.py`** - Simplified integration tests that work with basic dependencies
   - Tests all core Lambda functions
   - Tests data models and validation
   - Tests AWS service integrations (DynamoDB, SQS)
   - Tests error handling scenarios
   - Tests concurrent operations
   - Tests system integration

2. **`test_comprehensive_integration.py`** - Full-featured integration tests
   - End-to-end workflow testing
   - Mock external service integration
   - Complex callback scenarios
   - Performance and load testing
   - Comprehensive error scenarios

3. **`test_timeout_error_scenarios.py`** - Timeout and error scenario testing
   - Connection timeouts
   - HTTP error responses
   - Malformed callback handling
   - Dead letter queue processing
   - Lambda function timeouts
   - Memory exhaustion scenarios

4. **`test_load_scenarios.py`** - Load testing scenarios
   - Burst load testing
   - Sustained load testing
   - Gradual ramp-up testing
   - Spike recovery testing
   - Queue processing under load
   - Resource usage monitoring

### Supporting Files

5. **`mock_external_service.py`** - Mock external service for testing callbacks
   - Configurable response delays
   - Configurable failure rates
   - Automatic callback sending
   - Request history tracking
   - Multiple response scenarios

6. **`test_comprehensive_runner.py`** - Orchestrates comprehensive testing
   - Environment setup and teardown
   - Test execution coordination
   - Report generation
   - Performance metrics collection

7. **`test_config.py`** - Test configuration management
   - Centralized test settings
   - Environment-based configuration
   - Predefined test scenarios
   - Performance thresholds

8. **`test_utils.py`** - Testing utilities and helpers
   - AWS environment management
   - Test assertions
   - Data generators
   - Performance metrics
   - Test reporting

## Running Tests

### Quick Integration Tests
```bash
# Run simplified integration tests (recommended for CI/CD)
python -m pytest tests/test_integration_simple.py -v

# Run specific test categories
python -m pytest tests/test_integration_simple.py::TestSimpleIntegration::test_dynamodb_operations -v
```

### Comprehensive Integration Tests
```bash
# Run all comprehensive tests
python run_integration_tests.py

# Run specific comprehensive test suites
python -m pytest tests/test_comprehensive_integration.py -v
python -m pytest tests/test_timeout_error_scenarios.py -v
python -m pytest tests/test_load_scenarios.py -v
```

### Mock Service Testing
```bash
# Test with mock external services
python -m pytest tests/test_comprehensive_integration.py::TestComprehensiveIntegration::test_end_to_end_workflow_success -v
```

## Test Coverage

The integration tests cover the following requirements from the specification:

### Requirement 7.1 - Lambda Function Logic
- ✅ Request handler Lambda function
- ✅ Queue processor Lambda function  
- ✅ Callback handler Lambda function
- ✅ Status query Lambda function

### Requirement 7.2 - Step Functions Workflow
- ✅ Workflow execution simulation
- ✅ Task token management
- ✅ Timeout handling
- ✅ Error state transitions

### Requirement 7.3 - REST API Endpoints
- ✅ POST /jobs endpoint validation
- ✅ GET /jobs/{jobId} endpoint validation
- ✅ POST /callbacks endpoint validation
- ✅ Request/response format validation

### Requirement 7.4 - External Service Simulation
- ✅ Mock external API responses
- ✅ Callback webhook simulation
- ✅ Various response scenarios
- ✅ Failure mode simulation

### Requirement 7.5 - Error Handling and Recovery
- ✅ Connection timeout scenarios
- ✅ HTTP error responses
- ✅ Malformed data handling
- ✅ Dead letter queue processing
- ✅ Retry mechanisms
- ✅ Circuit breaker patterns

## Test Architecture

### Mock Services
- **Primary Service** (port 5000): Normal operation simulation
- **Slow Service** (port 5001): Timeout scenario testing
- **Failing Service** (port 5002): Error scenario testing

### AWS Resources (Mocked)
- **DynamoDB**: Job token storage and retrieval
- **SQS**: Message queuing with dead letter queue
- **Step Functions**: Workflow orchestration
- **CloudWatch**: Metrics and logging

### Test Data
- Various payload sizes (small, medium, large)
- Unicode and special character handling
- Complex nested data structures
- Edge case scenarios

## Performance Benchmarks

The tests validate the following performance requirements:

- **Response Time**: < 10 seconds average
- **Success Rate**: > 80% under normal load
- **Concurrent Requests**: Handle 10+ concurrent jobs
- **Memory Usage**: < 100MB growth under load
- **Queue Processing**: < 30 seconds per batch

## Continuous Integration

For CI/CD pipelines, use the simplified integration tests:

```yaml
# Example GitHub Actions step
- name: Run Integration Tests
  run: |
    python -m pytest tests/test_integration_simple.py -v --tb=short
    python -m pytest tests/test_integration_simple.py::TestSimpleIntegration::test_system_integration_basic -v
```

## Troubleshooting

### Common Issues

1. **Import Errors**: Ensure all dependencies are installed
2. **AWS Credentials**: Tests use moto for AWS mocking
3. **Port Conflicts**: Mock services use ports 5000-5002
4. **Timeout Issues**: Adjust test timeouts for slower environments

### Debug Mode

Enable debug logging for detailed test output:

```bash
export LOG_LEVEL=DEBUG
python -m pytest tests/test_integration_simple.py -v -s
```

## Test Reports

Test execution generates reports in the following formats:

- **Console Output**: Real-time test progress
- **JSON Reports**: Detailed test results with metrics
- **Performance Metrics**: Response times and success rates
- **Coverage Reports**: Code coverage analysis

## Contributing

When adding new integration tests:

1. Follow the existing test structure
2. Use appropriate fixtures for AWS resources
3. Mock external dependencies
4. Include both success and failure scenarios
5. Add performance assertions where applicable
6. Update this README with new test descriptions