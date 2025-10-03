"""
Mock external service for testing callback scenarios.
Provides a configurable mock service that can simulate various external API behaviors.
"""
import json
import time
import uuid
import threading
from datetime import datetime
from typing import Dict, List, Optional, Callable
from flask import Flask, request, jsonify
import requests
from werkzeug.serving import make_server


class MockExternalService:
    """
    Configurable mock external service for testing.
    
    Features:
    - Configurable response delays
    - Configurable failure rates
    - Automatic callback sending
    - Request history tracking
    - Multiple response scenarios
    """
    
    def __init__(self, host='127.0.0.1', port=5000):
        self.host = host
        self.port = port
        self.app = Flask(__name__)
        self.server = None
        self.server_thread = None
        
        # Configuration
        self.response_delay = 0.0
        self.failure_rate = 0.0
        self.callback_delay = 1.0
        self.callback_url = None
        self.auto_callback = True
        
        # State tracking
        self.received_requests = []
        self.sent_callbacks = []
        self.job_counter = 0
        
        # Response scenarios
        self.response_scenarios = {}
        self.default_response = {
            'status_code': 202,
            'response': {'status': 'accepted', 'message': 'Request accepted for processing'}
        }
        
        self._setup_routes()
    
    def _setup_routes(self):
        """Setup Flask routes for the mock service"""
        
        @self.app.route('/process', methods=['POST'])
        def process_request():
            """Main processing endpoint"""
            return self._handle_process_request()
        
        @self.app.route('/health', methods=['GET'])
        def health_check():
            """Health check endpoint"""
            return jsonify({'status': 'healthy', 'timestamp': datetime.now().isoformat()}), 200
        
        @self.app.route('/status', methods=['GET'])
        def service_status():
            """Service status and statistics"""
            return jsonify({
                'status': 'running',
                'requests_received': len(self.received_requests),
                'callbacks_sent': len(self.sent_callbacks),
                'configuration': {
                    'response_delay': self.response_delay,
                    'failure_rate': self.failure_rate,
                    'callback_delay': self.callback_delay,
                    'auto_callback': self.auto_callback
                }
            }), 200
        
        @self.app.route('/reset', methods=['POST'])
        def reset_service():
            """Reset service state"""
            self.received_requests.clear()
            self.sent_callbacks.clear()
            self.job_counter = 0
            return jsonify({'status': 'reset', 'timestamp': datetime.now().isoformat()}), 200
        
        @self.app.route('/configure', methods=['POST'])
        def configure_service():
            """Configure service behavior"""
            config = request.get_json()
            
            if 'response_delay' in config:
                self.response_delay = float(config['response_delay'])
            if 'failure_rate' in config:
                self.failure_rate = float(config['failure_rate'])
            if 'callback_delay' in config:
                self.callback_delay = float(config['callback_delay'])
            if 'auto_callback' in config:
                self.auto_callback = bool(config['auto_callback'])
            
            return jsonify({'status': 'configured', 'configuration': config}), 200
    
    def _handle_process_request(self):
        """Handle incoming process requests"""
        request_data = request.get_json() or {}
        
        # Record the request
        request_record = {
            'timestamp': datetime.now().isoformat(),
            'data': request_data,
            'headers': dict(request.headers),
            'remote_addr': request.remote_addr
        }
        self.received_requests.append(request_record)
        
        # Apply response delay
        if self.response_delay > 0:
            time.sleep(self.response_delay)
        
        # Check for failure simulation
        import random
        if random.random() < self.failure_rate:
            error_responses = [
                (500, {'error': 'Internal server error', 'code': 'INTERNAL_ERROR'}),
                (503, {'error': 'Service unavailable', 'code': 'SERVICE_UNAVAILABLE'}),
                (429, {'error': 'Too many requests', 'code': 'RATE_LIMITED'}),
                (502, {'error': 'Bad gateway', 'code': 'BAD_GATEWAY'})
            ]
            status_code, error_response = random.choice(error_responses)
            return jsonify(error_response), status_code
        
        # Check for custom response scenario
        scenario_key = request_data.get('scenario')
        if scenario_key and scenario_key in self.response_scenarios:
            scenario = self.response_scenarios[scenario_key]
            response_data = scenario['response'].copy()
            
            # Add job ID if not present
            if 'job_id' not in response_data:
                self.job_counter += 1
                response_data['job_id'] = f"mock-job-{self.job_counter}"
            
            # Schedule callback if configured
            if self.auto_callback and 'callback_url' in request_data:
                self._schedule_callback(response_data['job_id'], request_data)
            
            return jsonify(response_data), scenario['status_code']
        
        # Default successful response
        self.job_counter += 1
        job_id = f"mock-job-{self.job_counter}"
        
        response_data = self.default_response['response'].copy()
        response_data['job_id'] = job_id
        
        # Schedule callback if configured
        if self.auto_callback and 'callback_url' in request_data:
            self._schedule_callback(job_id, request_data)
        
        return jsonify(response_data), self.default_response['status_code']
    
    def _schedule_callback(self, job_id: str, original_request: Dict):
        """Schedule a callback to be sent after delay"""
        def send_callback():
            time.sleep(self.callback_delay)
            self._send_callback(job_id, original_request)
        
        callback_thread = threading.Thread(target=send_callback, daemon=True)
        callback_thread.start()
    
    def _send_callback(self, job_id: str, original_request: Dict):
        """Send callback to the callback URL"""
        callback_url = original_request.get('callback_url')
        if not callback_url:
            return
        
        # Determine callback payload based on scenario
        scenario_key = original_request.get('scenario')
        if scenario_key and scenario_key in self.response_scenarios:
            scenario = self.response_scenarios[scenario_key]
            callback_payload = scenario.get('callback', {
                'job_id': job_id,
                'status': 'success',
                'result': {'processed_data': f"Processed: {original_request.get('payload', {})}"}
            })
        else:
            # Default success callback
            callback_payload = {
                'job_id': job_id,
                'status': 'success',
                'result': {
                    'processed_data': f"Processed: {original_request.get('payload', {})}",
                    'completion_time': datetime.now().isoformat(),
                    'processing_duration': self.callback_delay
                }
            }
        
        try:
            response = requests.post(
                callback_url,
                json=callback_payload,
                timeout=10,
                headers={'Content-Type': 'application/json'}
            )
            
            callback_record = {
                'timestamp': datetime.now().isoformat(),
                'job_id': job_id,
                'callback_url': callback_url,
                'payload': callback_payload,
                'response_status': response.status_code,
                'success': response.status_code < 400
            }
            
        except Exception as e:
            callback_record = {
                'timestamp': datetime.now().isoformat(),
                'job_id': job_id,
                'callback_url': callback_url,
                'payload': callback_payload,
                'error': str(e),
                'success': False
            }
        
        self.sent_callbacks.append(callback_record)
    
    def start(self):
        """Start the mock service in a separate thread"""
        if self.server_thread and self.server_thread.is_alive():
            return  # Already running
        
        self._start_time = time.time()
        self.server = make_server(self.host, self.port, self.app, threaded=True)
        
        def run_server():
            self.server.serve_forever()
        
        self.server_thread = threading.Thread(target=run_server, daemon=True)
        self.server_thread.start()
        
        # Wait for server to start
        time.sleep(0.5)
    
    def stop(self):
        """Stop the mock service"""
        if self.server:
            self.server.shutdown()
            self.server = None
        
        if self.server_thread:
            self.server_thread.join(timeout=1.0)
            self.server_thread = None
    
    def configure(self, **kwargs):
        """Configure service behavior"""
        if 'response_delay' in kwargs:
            self.response_delay = float(kwargs['response_delay'])
        if 'failure_rate' in kwargs:
            self.failure_rate = float(kwargs['failure_rate'])
        if 'callback_delay' in kwargs:
            self.callback_delay = float(kwargs['callback_delay'])
        if 'auto_callback' in kwargs:
            self.auto_callback = bool(kwargs['auto_callback'])
    
    def add_response_scenario(self, scenario_key: str, status_code: int, 
                            response: Dict, callback: Optional[Dict] = None):
        """Add a custom response scenario"""
        self.response_scenarios[scenario_key] = {
            'status_code': status_code,
            'response': response,
            'callback': callback
        }
    
    def simulate_rate_limiting(self, requests_per_second: int = 5):
        """Simulate rate limiting by adding delays"""
        self.configure(response_delay=1.0 / requests_per_second)
    
    def simulate_intermittent_failures(self, failure_rate: float = 0.3):
        """Simulate intermittent failures"""
        self.configure(failure_rate=failure_rate)
    
    def get_statistics(self) -> Dict:
        """Get service statistics"""
        return {
            'requests_received': len(self.received_requests),
            'callbacks_sent': len(self.sent_callbacks),
            'successful_callbacks': len([c for c in self.sent_callbacks if c.get('success', False)]),
            'failed_callbacks': len([c for c in self.sent_callbacks if not c.get('success', True)]),
            'average_response_delay': self.response_delay,
            'current_failure_rate': self.failure_rate,
            'uptime': time.time() - getattr(self, '_start_time', time.time())
        }
    
    def get_received_requests(self) -> List[Dict]:
        """Get list of received requests"""
        return self.received_requests.copy()
    
    def get_sent_callbacks(self) -> List[Dict]:
        """Get list of sent callbacks"""
        return self.sent_callbacks.copy()
    
    def clear_history(self):
        """Clear request and callback history"""
        self.received_requests.clear()
        self.sent_callbacks.clear()
        self.job_counter = 0
    
    def wait_for_requests(self, count: int, timeout: float = 10.0) -> bool:
        """Wait for a specific number of requests to be received"""
        start_time = time.time()
        while len(self.received_requests) < count:
            if time.time() - start_time > timeout:
                return False
            time.sleep(0.1)
        return True
    
    def wait_for_callbacks(self, count: int, timeout: float = 10.0) -> bool:
        """Wait for a specific number of callbacks to be sent"""
        start_time = time.time()
        while len(self.sent_callbacks) < count:
            if time.time() - start_time > timeout:
                return False
            time.sleep(0.1)
        return True
    
    @property
    def url(self) -> str:
        """Get the base URL of the mock service"""
        return f"http://{self.host}:{self.port}"
    
    @property
    def process_url(self) -> str:
        """Get the process endpoint URL"""
        return f"{self.url}/process"
    
    @property
    def health_url(self) -> str:
        """Get the health check URL"""
        return f"{self.url}/health"


class MockExternalServiceManager:
    """Manager for multiple mock external services"""
    
    def __init__(self):
        self.services = {}
        self.port_counter = 5000
    
    def create_service(self, name: str, **kwargs) -> MockExternalService:
        """Create a new mock service"""
        if name in self.services:
            raise ValueError(f"Service '{name}' already exists")
        
        port = kwargs.get('port', self.port_counter)
        self.port_counter += 1
        
        service = MockExternalService(port=port, **kwargs)
        self.services[name] = service
        return service
    
    def get_service(self, name: str) -> Optional[MockExternalService]:
        """Get an existing service by name"""
        return self.services.get(name)
    
    def start_all(self):
        """Start all services"""
        for service in self.services.values():
            service.start()
    
    def stop_all(self):
        """Stop all services"""
        for service in self.services.values():
            service.stop()
        self.services.clear()
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.stop_all()


# Convenience functions for testing
def create_mock_service(port: int = 5000, **kwargs) -> MockExternalService:
    """Create and start a mock external service"""
    service = MockExternalService(port=port, **kwargs)
    service.start()
    return service


def create_failing_service(port: int = 5001, failure_rate: float = 0.8) -> MockExternalService:
    """Create a mock service that fails frequently"""
    service = MockExternalService(port=port)
    service.configure(failure_rate=failure_rate, auto_callback=False)
    service.start()
    return service


def create_slow_service(port: int = 5002, response_delay: float = 2.0, 
                       callback_delay: float = 5.0) -> MockExternalService:
    """Create a mock service with slow responses"""
    service = MockExternalService(port=port)
    service.configure(response_delay=response_delay, callback_delay=callback_delay)
    service.start()
    return service


if __name__ == "__main__":
    # Example usage
    service = create_mock_service(port=5000)
    
    try:
        print(f"Mock service running at {service.url}")
        print("Press Ctrl+C to stop")
        
        # Keep the service running
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\nStopping service...")
        service.stop()