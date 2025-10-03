#!/usr/bin/env python3
"""
Integration test runner script for the async external API handler.
Runs comprehensive integration tests and generates reports.
"""
import sys
import os
import subprocess
from datetime import datetime

def main():
    """Main function to run integration tests"""
    print("Async External API Handler - Integration Test Suite")
    print("=" * 60)
    print(f"Started at: {datetime.now()}")
    print()
    
    # Add current directory to Python path
    current_dir = os.path.dirname(os.path.abspath(__file__))
    sys.path.insert(0, current_dir)
    
    try:
        # Run the comprehensive test runner
        from tests.test_comprehensive_runner import run_comprehensive_tests
        
        print("Running comprehensive integration tests...")
        run_comprehensive_tests()
        
        print("\n✓ Integration test suite completed successfully!")
        return 0
        
    except ImportError as e:
        print(f"✗ Import error: {e}")
        print("Make sure all dependencies are installed and the project structure is correct.")
        return 1
        
    except Exception as e:
        print(f"✗ Test execution failed: {e}")
        return 1

if __name__ == "__main__":
    exit_code = main()
    sys.exit(exit_code)