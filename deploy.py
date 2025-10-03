#!/usr/bin/env python3
"""
Deployment script for Async External API Handler CDK Stack
"""
import os
import sys
import subprocess
import json
import argparse
from typing import Dict, Any, Optional


class StackDeployer:
    """
    CDK Stack deployment and management utility
    """
    
    def __init__(self, environment: str = "dev"):
        self.environment = environment
        self.stack_name = f"AsyncExternalApiStack-{environment}"
        
    def validate_prerequisites(self) -> bool:
        """
        Validate deployment prerequisites
        
        Returns:
            True if all prerequisites are met
        """
        print("Validating deployment prerequisites...")
        
        # Check if CDK is installed
        try:
            result = subprocess.run(["cdk", "--version"], capture_output=True, text=True)
            if result.returncode != 0:
                print("ERROR: AWS CDK is not installed or not in PATH")
                return False
            print(f"✓ CDK version: {result.stdout.strip()}")
        except FileNotFoundError:
            print("ERROR: AWS CDK is not installed")
            return False
        
        # Check if AWS credentials are configured
        try:
            result = subprocess.run(["aws", "sts", "get-caller-identity"], capture_output=True, text=True)
            if result.returncode != 0:
                print("ERROR: AWS credentials not configured")
                return False
            identity = json.loads(result.stdout)
            print(f"✓ AWS Account: {identity.get('Account')}")
            print(f"✓ AWS User/Role: {identity.get('Arn')}")
        except (FileNotFoundError, json.JSONDecodeError):
            print("ERROR: AWS CLI not installed or credentials not configured")
            return False
        
        # Check if Python dependencies are installed
        try:
            import aws_cdk
            print(f"✓ AWS CDK Python library version: {aws_cdk.__version__}")
        except ImportError:
            print("ERROR: AWS CDK Python library not installed")
            print("Run: pip install -r requirements.txt")
            return False
        
        return True
    
    def bootstrap_environment(self) -> bool:
        """
        Bootstrap CDK environment if needed
        
        Returns:
            True if bootstrap successful
        """
        print("Checking CDK bootstrap status...")
        
        try:
            # Check if environment is already bootstrapped
            result = subprocess.run([
                "aws", "cloudformation", "describe-stacks", 
                "--stack-name", "CDKToolkit"
            ], capture_output=True, text=True)
            
            if result.returncode == 0:
                print("✓ CDK environment already bootstrapped")
                return True
            
            print("Bootstrapping CDK environment...")
            result = subprocess.run(["cdk", "bootstrap"], check=True)
            print("✓ CDK environment bootstrapped successfully")
            return True
            
        except subprocess.CalledProcessError as e:
            print(f"ERROR: Failed to bootstrap CDK environment: {e}")
            return False
    
    def synthesize_stack(self) -> bool:
        """
        Synthesize CDK stack to validate template
        
        Returns:
            True if synthesis successful
        """
        print("Synthesizing CDK stack...")
        
        try:
            env = os.environ.copy()
            env["ENVIRONMENT_NAME"] = self.environment
            
            result = subprocess.run([
                "cdk", "synth", self.stack_name
            ], env=env, check=True, capture_output=True, text=True)
            
            print("✓ Stack synthesis successful")
            return True
            
        except subprocess.CalledProcessError as e:
            print(f"ERROR: Stack synthesis failed: {e}")
            if e.stderr:
                print(f"Error details: {e.stderr}")
            return False
    
    def deploy_stack(self, auto_approve: bool = False) -> bool:
        """
        Deploy CDK stack
        
        Args:
            auto_approve: Skip confirmation prompts
            
        Returns:
            True if deployment successful
        """
        print(f"Deploying stack: {self.stack_name}")
        
        try:
            env = os.environ.copy()
            env["ENVIRONMENT_NAME"] = self.environment
            
            cmd = ["cdk", "deploy", self.stack_name]
            if auto_approve:
                cmd.append("--require-approval=never")
            
            result = subprocess.run(cmd, env=env, check=True)
            print("✓ Stack deployment successful")
            return True
            
        except subprocess.CalledProcessError as e:
            print(f"ERROR: Stack deployment failed: {e}")
            return False
    
    def update_stack(self, auto_approve: bool = False) -> bool:
        """
        Update existing CDK stack
        
        Args:
            auto_approve: Skip confirmation prompts
            
        Returns:
            True if update successful
        """
        print(f"Updating stack: {self.stack_name}")
        
        # Check if stack exists
        if not self.stack_exists():
            print("Stack does not exist. Use deploy command instead.")
            return False
        
        # Show diff first
        if not auto_approve:
            print("Showing stack differences...")
            try:
                env = os.environ.copy()
                env["ENVIRONMENT_NAME"] = self.environment
                
                subprocess.run([
                    "cdk", "diff", self.stack_name
                ], env=env, check=True)
            except subprocess.CalledProcessError:
                print("Warning: Could not show stack diff")
        
        return self.deploy_stack(auto_approve)
    
    def destroy_stack(self, auto_approve: bool = False) -> bool:
        """
        Destroy CDK stack
        
        Args:
            auto_approve: Skip confirmation prompts
            
        Returns:
            True if destruction successful
        """
        print(f"Destroying stack: {self.stack_name}")
        
        if not auto_approve:
            confirm = input("Are you sure you want to destroy the stack? (yes/no): ")
            if confirm.lower() != "yes":
                print("Stack destruction cancelled")
                return False
        
        try:
            env = os.environ.copy()
            env["ENVIRONMENT_NAME"] = self.environment
            
            cmd = ["cdk", "destroy", self.stack_name]
            if auto_approve:
                cmd.append("--force")
            
            result = subprocess.run(cmd, env=env, check=True)
            print("✓ Stack destruction successful")
            return True
            
        except subprocess.CalledProcessError as e:
            print(f"ERROR: Stack destruction failed: {e}")
            return False
    
    def stack_exists(self) -> bool:
        """
        Check if stack exists
        
        Returns:
            True if stack exists
        """
        try:
            result = subprocess.run([
                "aws", "cloudformation", "describe-stacks", 
                "--stack-name", self.stack_name
            ], capture_output=True, text=True)
            
            return result.returncode == 0
            
        except subprocess.CalledProcessError:
            return False
    
    def get_stack_outputs(self) -> Optional[Dict[str, Any]]:
        """
        Get stack outputs
        
        Returns:
            Dict of stack outputs or None if stack doesn't exist
        """
        try:
            result = subprocess.run([
                "aws", "cloudformation", "describe-stacks", 
                "--stack-name", self.stack_name
            ], capture_output=True, text=True, check=True)
            
            stack_info = json.loads(result.stdout)
            stacks = stack_info.get("Stacks", [])
            
            if not stacks:
                return None
            
            outputs = {}
            for output in stacks[0].get("Outputs", []):
                outputs[output["OutputKey"]] = output["OutputValue"]
            
            return outputs
            
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            return None


def main():
    """
    Main deployment script entry point
    """
    parser = argparse.ArgumentParser(description="Deploy Async External API Handler CDK Stack")
    parser.add_argument("command", choices=["deploy", "update", "destroy", "synth", "outputs"],
                       help="Deployment command")
    parser.add_argument("--environment", "-e", default="dev",
                       help="Environment name (default: dev)")
    parser.add_argument("--auto-approve", "-y", action="store_true",
                       help="Skip confirmation prompts")
    
    args = parser.parse_args()
    
    deployer = StackDeployer(args.environment)
    
    # Validate prerequisites for all commands except outputs
    if args.command != "outputs":
        if not deployer.validate_prerequisites():
            sys.exit(1)
        
        if not deployer.bootstrap_environment():
            sys.exit(1)
    
    # Execute command
    success = False
    
    if args.command == "deploy":
        if deployer.synthesize_stack():
            success = deployer.deploy_stack(args.auto_approve)
    
    elif args.command == "update":
        if deployer.synthesize_stack():
            success = deployer.update_stack(args.auto_approve)
    
    elif args.command == "destroy":
        success = deployer.destroy_stack(args.auto_approve)
    
    elif args.command == "synth":
        success = deployer.synthesize_stack()
    
    elif args.command == "outputs":
        outputs = deployer.get_stack_outputs()
        if outputs:
            print("Stack Outputs:")
            for key, value in outputs.items():
                print(f"  {key}: {value}")
            success = True
        else:
            print("No stack outputs found or stack does not exist")
            success = False
    
    if success:
        print(f"\n✓ Command '{args.command}' completed successfully")
        sys.exit(0)
    else:
        print(f"\n✗ Command '{args.command}' failed")
        sys.exit(1)


if __name__ == "__main__":
    main()