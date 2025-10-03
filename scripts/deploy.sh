#!/bin/bash
# Deployment script for Async External API Handler
# Usage: ./scripts/deploy.sh [environment] [command] [options]

set -e

# Default values
ENVIRONMENT=${1:-dev}
COMMAND=${2:-deploy}
AUTO_APPROVE=${3:-false}

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Validate environment
validate_environment() {
    case $ENVIRONMENT in
        dev|staging|prod)
            log_info "Deploying to environment: $ENVIRONMENT"
            ;;
        *)
            log_error "Invalid environment: $ENVIRONMENT. Must be dev, staging, or prod"
            exit 1
            ;;
    esac
}

# Check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    # Check if required tools are installed
    command -v python3 >/dev/null 2>&1 || { log_error "Python 3 is required but not installed"; exit 1; }
    command -v aws >/dev/null 2>&1 || { log_error "AWS CLI is required but not installed"; exit 1; }
    command -v cdk >/dev/null 2>&1 || { log_error "AWS CDK CLI is required but not installed"; exit 1; }
    
    # Check AWS credentials
    aws sts get-caller-identity >/dev/null 2>&1 || { log_error "AWS credentials not configured"; exit 1; }
    
    # Check Python dependencies
    python3 -c "import aws_cdk" 2>/dev/null || { log_error "AWS CDK Python library not installed. Run: pip install -r requirements.txt"; exit 1; }
    
    log_success "All prerequisites met"
}

# Set environment variables based on environment
set_environment_variables() {
    export ENVIRONMENT_NAME=$ENVIRONMENT
    
    case $ENVIRONMENT in
        dev)
            export EXTERNAL_API_ENDPOINT=${EXTERNAL_API_ENDPOINT:-"https://dev-api.example.com"}
            export RATE_LIMIT_PER_SECOND=${RATE_LIMIT_PER_SECOND:-"5"}
            export MAX_QUEUE_SIZE=${MAX_QUEUE_SIZE:-"500"}
            export CALLBACK_TIMEOUT_SECONDS=${CALLBACK_TIMEOUT_SECONDS:-"3600"}
            ;;
        staging)
            export EXTERNAL_API_ENDPOINT=${EXTERNAL_API_ENDPOINT:-"https://staging-api.example.com"}
            export RATE_LIMIT_PER_SECOND=${RATE_LIMIT_PER_SECOND:-"10"}
            export MAX_QUEUE_SIZE=${MAX_QUEUE_SIZE:-"1000"}
            export CALLBACK_TIMEOUT_SECONDS=${CALLBACK_TIMEOUT_SECONDS:-"43200"}
            ;;
        prod)
            export EXTERNAL_API_ENDPOINT=${EXTERNAL_API_ENDPOINT:-"https://api.example.com"}
            export RATE_LIMIT_PER_SECOND=${RATE_LIMIT_PER_SECOND:-"20"}
            export MAX_QUEUE_SIZE=${MAX_QUEUE_SIZE:-"2000"}
            export CALLBACK_TIMEOUT_SECONDS=${CALLBACK_TIMEOUT_SECONDS:-"86400"}
            ;;
    esac
    
    log_info "Environment variables set for $ENVIRONMENT"
}

# Bootstrap CDK if needed
bootstrap_cdk() {
    log_info "Checking CDK bootstrap status..."
    
    if aws cloudformation describe-stacks --stack-name CDKToolkit >/dev/null 2>&1; then
        log_success "CDK already bootstrapped"
    else
        log_info "Bootstrapping CDK..."
        cdk bootstrap
        log_success "CDK bootstrap completed"
    fi
}

# Deploy stack
deploy_stack() {
    local stack_name="AsyncExternalApiStack-$ENVIRONMENT"
    
    log_info "Synthesizing stack: $stack_name"
    cdk synth $stack_name
    
    log_info "Deploying stack: $stack_name"
    if [ "$AUTO_APPROVE" = "true" ]; then
        cdk deploy $stack_name --require-approval=never
    else
        cdk deploy $stack_name
    fi
    
    log_success "Stack deployment completed"
}

# Update stack
update_stack() {
    local stack_name="AsyncExternalApiStack-$ENVIRONMENT"
    
    log_info "Showing stack differences..."
    cdk diff $stack_name || true
    
    if [ "$AUTO_APPROVE" != "true" ]; then
        read -p "Do you want to proceed with the update? (y/N): " -n 1 -r
        echo
        if [[ ! $REPLY =~ ^[Yy]$ ]]; then
            log_warning "Update cancelled"
            exit 0
        fi
    fi
    
    deploy_stack
}

# Destroy stack
destroy_stack() {
    local stack_name="AsyncExternalApiStack-$ENVIRONMENT"
    
    if [ "$ENVIRONMENT" = "prod" ] && [ "$AUTO_APPROVE" != "true" ]; then
        log_warning "You are about to destroy the PRODUCTION stack!"
        read -p "Type 'DELETE' to confirm: " -r
        if [ "$REPLY" != "DELETE" ]; then
            log_warning "Destruction cancelled"
            exit 0
        fi
    fi
    
    log_info "Destroying stack: $stack_name"
    if [ "$AUTO_APPROVE" = "true" ]; then
        cdk destroy $stack_name --force
    else
        cdk destroy $stack_name
    fi
    
    log_success "Stack destruction completed"
}

# Show stack outputs
show_outputs() {
    local stack_name="AsyncExternalApiStack-$ENVIRONMENT"
    
    log_info "Retrieving stack outputs for: $stack_name"
    python deploy.py outputs --environment $ENVIRONMENT
}

# Run health checks
run_health_checks() {
    local stack_name="AsyncExternalApiStack-$ENVIRONMENT"
    
    log_info "Running post-deployment health checks..."
    
    # Check if stack exists and is in good state
    if aws cloudformation describe-stacks --stack-name $stack_name --query 'Stacks[0].StackStatus' --output text 2>/dev/null | grep -q "COMPLETE"; then
        log_success "Stack is in healthy state"
    else
        log_error "Stack is not in a healthy state"
        return 1
    fi
    
    # Get API Gateway URL and test basic connectivity
    local api_url=$(aws cloudformation describe-stacks --stack-name $stack_name --query 'Stacks[0].Outputs[?OutputKey==`ApiGatewayUrlOutput`].OutputValue' --output text 2>/dev/null)
    
    if [ -n "$api_url" ]; then
        log_info "Testing API Gateway connectivity..."
        if curl -s -f "${api_url}health" >/dev/null 2>&1; then
            log_success "API Gateway is accessible"
        else
            log_warning "API Gateway health check failed (this may be expected if no health endpoint exists)"
        fi
    fi
    
    log_success "Health checks completed"
}

# Main execution
main() {
    validate_environment
    check_prerequisites
    set_environment_variables
    
    case $COMMAND in
        deploy)
            bootstrap_cdk
            deploy_stack
            run_health_checks
            show_outputs
            ;;
        update)
            bootstrap_cdk
            update_stack
            run_health_checks
            show_outputs
            ;;
        destroy)
            destroy_stack
            ;;
        synth)
            cdk synth "AsyncExternalApiStack-$ENVIRONMENT"
            ;;
        diff)
            cdk diff "AsyncExternalApiStack-$ENVIRONMENT"
            ;;
        outputs)
            show_outputs
            ;;
        health)
            run_health_checks
            ;;
        *)
            log_error "Invalid command: $COMMAND"
            echo "Usage: $0 [environment] [command] [auto-approve]"
            echo "Commands: deploy, update, destroy, synth, diff, outputs, health"
            echo "Environments: dev, staging, prod"
            exit 1
            ;;
    esac
}

# Run main function
main "$@"