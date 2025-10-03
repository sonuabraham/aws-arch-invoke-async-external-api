#!/usr/bin/env python3
"""
AWS CDK App entry point for Async External API Handler
"""
import os
import aws_cdk as cdk
from async_external_api_handler.async_external_api_stack import AsyncExternalApiStack


def get_environment_config() -> dict:
    """
    Get environment-specific configuration from environment variables or defaults
    
    Returns:
        Dict containing environment configuration
    """
    return {
        "environment_name": os.getenv("ENVIRONMENT_NAME", "dev"),
        "external_api_endpoint": os.getenv("EXTERNAL_API_ENDPOINT", "https://api.example.com"),
        "rate_limit_per_second": int(os.getenv("RATE_LIMIT_PER_SECOND", "10")),
        "max_queue_size": int(os.getenv("MAX_QUEUE_SIZE", "1000")),
        "callback_timeout_seconds": int(os.getenv("CALLBACK_TIMEOUT_SECONDS", "86400"))
    }


def create_stack_name(environment_name: str) -> str:
    """
    Create stack name based on environment
    
    Args:
        environment_name: Environment name (dev, staging, prod)
        
    Returns:
        Stack name
    """
    return f"AsyncExternalApiStack-{environment_name}"


def main():
    """
    Main CDK app entry point with environment configuration support
    """
    app = cdk.App()
    
    # Get configuration from environment variables or context
    config = get_environment_config()
    
    # Allow override from CDK context
    environment_name = app.node.try_get_context("environment") or config["environment_name"]
    external_api_endpoint = app.node.try_get_context("external_api_endpoint") or config["external_api_endpoint"]
    rate_limit_per_second = app.node.try_get_context("rate_limit_per_second") or config["rate_limit_per_second"]
    max_queue_size = app.node.try_get_context("max_queue_size") or config["max_queue_size"]
    callback_timeout_seconds = app.node.try_get_context("callback_timeout_seconds") or config["callback_timeout_seconds"]
    
    # Create stack with environment-specific configuration
    stack_name = create_stack_name(environment_name)
    
    stack = AsyncExternalApiStack(
        app, 
        stack_name,
        environment_name=environment_name,
        external_api_endpoint=external_api_endpoint,
        rate_limit_per_second=rate_limit_per_second,
        max_queue_size=max_queue_size,
        callback_timeout_seconds=callback_timeout_seconds,
        env=cdk.Environment(
            account=os.getenv("CDK_DEFAULT_ACCOUNT"),
            region=os.getenv("CDK_DEFAULT_REGION", "us-east-1")
        ),
        description=f"Async External API Handler Stack for {environment_name} environment"
    )
    
    # Add stack outputs as CDK outputs
    outputs = stack.get_stack_outputs()
    for key, value in outputs.items():
        cdk.CfnOutput(
            stack,
            f"{key.replace('_', '-').title()}Output",
            value=str(value),
            description=f"Stack output: {key}",
            export_name=f"{stack_name}-{key.replace('_', '-')}"
        )
    
    app.synth()


if __name__ == "__main__":
    main()