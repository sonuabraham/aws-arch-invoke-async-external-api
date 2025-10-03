"""
Comprehensive alerting configuration for the async external API handler.
Defines alert thresholds, escalation policies, and notification channels.
"""
from typing import Dict, List, Optional, Any
from dataclasses import dataclass
from enum import Enum
from datetime import timedelta

from .error_handling import ErrorType, ErrorSeverity


class AlertSeverity(Enum):
    """Alert severity levels"""
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"
    EMERGENCY = "emergency"


class AlertChannel(Enum):
    """Alert notification channels"""
    SNS = "sns"
    EMAIL = "email"
    SLACK = "slack"
    PAGERDUTY = "pagerduty"
    CLOUDWATCH = "cloudwatch"


@dataclass
class AlertThreshold:
    """Alert threshold configuration"""
    metric_name: str
    threshold_value: float
    comparison_operator: str  # >, <, >=, <=, ==
    evaluation_periods: int
    datapoints_to_alarm: int
    period_seconds: int
    severity: AlertSeverity
    channels: List[AlertChannel]
    description: str
    runbook_url: Optional[str] = None


@dataclass
class EscalationPolicy:
    """Alert escalation policy"""
    name: str
    escalation_levels: List[Dict[str, Any]]
    escalation_delay_minutes: int
    max_escalations: int


class AlertingConfiguration:
    """
    Comprehensive alerting configuration for the async external API handler
    """
    
    def __init__(self):
        """Initialize alerting configuration"""
        self.alert_thresholds = self._define_alert_thresholds()
        self.escalation_policies = self._define_escalation_policies()
        self.notification_templates = self._define_notification_templates()
        self.suppression_rules = self._define_suppression_rules()
    
    def _define_alert_thresholds(self) -> List[AlertThreshold]:
        """
        Define comprehensive alert thresholds for all system components
        
        Returns:
            List of alert threshold configurations
        """
        return [
            # Lambda Function Alerts
            AlertThreshold(
                metric_name="lambda_error_rate",
                threshold_value=5.0,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,  # 5 minutes
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS, AlertChannel.CLOUDWATCH],
                description="High Lambda function error rate detected",
                runbook_url="https://docs.company.com/runbooks/lambda-errors"
            ),
            
            AlertThreshold(
                metric_name="lambda_duration",
                threshold_value=10000,  # 10 seconds
                comparison_operator=">=",
                evaluation_periods=3,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="Lambda function duration exceeding threshold"
            ),
            
            AlertThreshold(
                metric_name="lambda_throttles",
                threshold_value=1,
                comparison_operator=">=",
                evaluation_periods=1,
                datapoints_to_alarm=1,
                period_seconds=300,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="Lambda function throttling detected"
            ),
            
            # SQS Queue Alerts
            AlertThreshold(
                metric_name="sqs_queue_size",
                threshold_value=1000,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="SQS queue size exceeding threshold"
            ),
            
            AlertThreshold(
                metric_name="sqs_queue_size",
                threshold_value=5000,
                comparison_operator=">=",
                evaluation_periods=1,
                datapoints_to_alarm=1,
                period_seconds=300,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="SQS queue size critically high"
            ),
            
            AlertThreshold(
                metric_name="sqs_old_messages",
                threshold_value=3600,  # 1 hour
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="Old messages detected in SQS queue"
            ),
            
            AlertThreshold(
                metric_name="sqs_dlq_messages",
                threshold_value=1,
                comparison_operator=">=",
                evaluation_periods=1,
                datapoints_to_alarm=1,
                period_seconds=60,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="Messages detected in dead letter queue"
            ),
            
            # Step Functions Alerts
            AlertThreshold(
                metric_name="stepfunctions_execution_failed",
                threshold_value=2,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="Step Functions execution failures detected"
            ),
            
            AlertThreshold(
                metric_name="stepfunctions_execution_timeout",
                threshold_value=82800000,  # 23 hours in milliseconds
                comparison_operator=">=",
                evaluation_periods=1,
                datapoints_to_alarm=1,
                period_seconds=3600,  # 1 hour
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="Step Functions execution approaching timeout"
            ),
            
            # DynamoDB Alerts
            AlertThreshold(
                metric_name="dynamodb_throttled_requests",
                threshold_value=5,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="DynamoDB throttled requests detected"
            ),
            
            AlertThreshold(
                metric_name="dynamodb_error_rate",
                threshold_value=10,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="High DynamoDB error rate detected"
            ),
            
            # Application-Specific Alerts
            AlertThreshold(
                metric_name="external_api_failure_rate",
                threshold_value=10,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=600,  # 10 minutes
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="High external API failure rate detected"
            ),
            
            AlertThreshold(
                metric_name="external_api_failure_rate",
                threshold_value=50,
                comparison_operator=">=",
                evaluation_periods=1,
                datapoints_to_alarm=1,
                period_seconds=600,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="Critical external API failure rate"
            ),
            
            AlertThreshold(
                metric_name="job_failure_rate",
                threshold_value=20,
                comparison_operator=">=",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=900,  # 15 minutes
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="High job failure rate detected"
            ),
            
            AlertThreshold(
                metric_name="circuit_breaker_open",
                threshold_value=1,
                comparison_operator=">=",
                evaluation_periods=1,
                datapoints_to_alarm=1,
                period_seconds=60,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="Circuit breaker opened - external API unavailable"
            ),
            
            AlertThreshold(
                metric_name="rate_limiting_active",
                threshold_value=50,
                comparison_operator=">=",
                evaluation_periods=3,
                datapoints_to_alarm=3,
                period_seconds=300,
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="High rate limiting activity detected"
            ),
            
            # System Health Alerts
            AlertThreshold(
                metric_name="system_availability",
                threshold_value=99.0,
                comparison_operator="<",
                evaluation_periods=2,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.CRITICAL,
                channels=[AlertChannel.SNS, AlertChannel.PAGERDUTY],
                description="System availability below threshold"
            ),
            
            AlertThreshold(
                metric_name="end_to_end_latency",
                threshold_value=30000,  # 30 seconds
                comparison_operator=">=",
                evaluation_periods=3,
                datapoints_to_alarm=2,
                period_seconds=300,
                severity=AlertSeverity.WARNING,
                channels=[AlertChannel.SNS],
                description="High end-to-end processing latency"
            )
        ]
    
    def _define_escalation_policies(self) -> List[EscalationPolicy]:
        """
        Define escalation policies for different alert severities
        
        Returns:
            List of escalation policies
        """
        return [
            EscalationPolicy(
                name="standard_escalation",
                escalation_levels=[
                    {
                        "level": 1,
                        "channels": [AlertChannel.SNS],
                        "delay_minutes": 0
                    },
                    {
                        "level": 2,
                        "channels": [AlertChannel.EMAIL, AlertChannel.SLACK],
                        "delay_minutes": 15
                    },
                    {
                        "level": 3,
                        "channels": [AlertChannel.PAGERDUTY],
                        "delay_minutes": 30
                    }
                ],
                escalation_delay_minutes=15,
                max_escalations=3
            ),
            
            EscalationPolicy(
                name="critical_escalation",
                escalation_levels=[
                    {
                        "level": 1,
                        "channels": [AlertChannel.SNS, AlertChannel.PAGERDUTY],
                        "delay_minutes": 0
                    },
                    {
                        "level": 2,
                        "channels": [AlertChannel.EMAIL, AlertChannel.SLACK],
                        "delay_minutes": 5
                    }
                ],
                escalation_delay_minutes=5,
                max_escalations=2
            ),
            
            EscalationPolicy(
                name="emergency_escalation",
                escalation_levels=[
                    {
                        "level": 1,
                        "channels": [AlertChannel.PAGERDUTY, AlertChannel.SNS, AlertChannel.SLACK],
                        "delay_minutes": 0
                    }
                ],
                escalation_delay_minutes=0,
                max_escalations=1
            )
        ]
    
    def _define_notification_templates(self) -> Dict[AlertSeverity, Dict[str, str]]:
        """
        Define notification templates for different alert severities
        
        Returns:
            Dictionary mapping alert severities to notification templates
        """
        return {
            AlertSeverity.INFO: {
                "subject": "[INFO] AsyncExternalApiHandler - {alert_name}",
                "body": """
Information Alert: {alert_name}

Description: {description}
Metric: {metric_name}
Current Value: {current_value}
Threshold: {threshold_value}
Time: {timestamp}

This is an informational alert that does not require immediate action.

Dashboard: {dashboard_url}
Runbook: {runbook_url}
                """.strip()
            },
            
            AlertSeverity.WARNING: {
                "subject": "[WARNING] AsyncExternalApiHandler - {alert_name}",
                "body": """
⚠️ WARNING ALERT: {alert_name}

Description: {description}
Metric: {metric_name}
Current Value: {current_value}
Threshold: {threshold_value}
Time: {timestamp}

This alert indicates a potential issue that should be investigated.

Recommended Actions:
1. Check the system dashboard for trends
2. Review recent deployments or changes
3. Monitor for escalation to critical status

Dashboard: {dashboard_url}
Runbook: {runbook_url}
                """.strip()
            },
            
            AlertSeverity.CRITICAL: {
                "subject": "[CRITICAL] AsyncExternalApiHandler - {alert_name}",
                "body": """
🚨 CRITICAL ALERT: {alert_name}

Description: {description}
Metric: {metric_name}
Current Value: {current_value}
Threshold: {threshold_value}
Time: {timestamp}

IMMEDIATE ACTION REQUIRED

This alert indicates a serious issue affecting system functionality.

Immediate Actions:
1. Acknowledge this alert
2. Check system status and error logs
3. Follow the incident response runbook
4. Escalate to on-call engineer if needed

Dashboard: {dashboard_url}
Runbook: {runbook_url}
Incident Response: {incident_response_url}
                """.strip()
            },
            
            AlertSeverity.EMERGENCY: {
                "subject": "[EMERGENCY] AsyncExternalApiHandler - SYSTEM DOWN",
                "body": """
🔥 EMERGENCY ALERT: {alert_name}

Description: {description}
Metric: {metric_name}
Current Value: {current_value}
Threshold: {threshold_value}
Time: {timestamp}

SYSTEM OUTAGE - ALL HANDS ON DECK

This alert indicates a complete system failure or major outage.

Emergency Actions:
1. Immediately acknowledge this alert
2. Activate incident response team
3. Begin emergency procedures
4. Notify stakeholders
5. Start war room if necessary

Dashboard: {dashboard_url}
Runbook: {runbook_url}
Incident Response: {incident_response_url}
Emergency Contacts: {emergency_contacts}
                """.strip()
            }
        }
    
    def _define_suppression_rules(self) -> List[Dict[str, Any]]:
        """
        Define alert suppression rules to prevent alert fatigue
        
        Returns:
            List of suppression rule configurations
        """
        return [
            {
                "name": "maintenance_window_suppression",
                "description": "Suppress alerts during scheduled maintenance",
                "conditions": {
                    "maintenance_mode": True,
                    "time_window": {
                        "start": "02:00",
                        "end": "04:00",
                        "timezone": "UTC"
                    }
                },
                "suppressed_severities": [AlertSeverity.INFO, AlertSeverity.WARNING],
                "duration_minutes": 120
            },
            
            {
                "name": "deployment_suppression",
                "description": "Suppress non-critical alerts during deployments",
                "conditions": {
                    "deployment_in_progress": True
                },
                "suppressed_severities": [AlertSeverity.INFO, AlertSeverity.WARNING],
                "duration_minutes": 30
            },
            
            {
                "name": "flapping_suppression",
                "description": "Suppress alerts that are flapping",
                "conditions": {
                    "alert_frequency": "> 5 per hour",
                    "alert_pattern": "flapping"
                },
                "suppressed_severities": [AlertSeverity.INFO, AlertSeverity.WARNING],
                "duration_minutes": 60
            },
            
            {
                "name": "dependency_suppression",
                "description": "Suppress downstream alerts when upstream service is down",
                "conditions": {
                    "upstream_service_status": "DOWN"
                },
                "suppressed_severities": [AlertSeverity.WARNING],
                "duration_minutes": 15
            }
        ]
    
    def get_alert_threshold(self, metric_name: str) -> Optional[AlertThreshold]:
        """
        Get alert threshold configuration for a specific metric
        
        Args:
            metric_name: Name of the metric
            
        Returns:
            Alert threshold configuration or None if not found
        """
        for threshold in self.alert_thresholds:
            if threshold.metric_name == metric_name:
                return threshold
        return None
    
    def get_escalation_policy(self, policy_name: str) -> Optional[EscalationPolicy]:
        """
        Get escalation policy by name
        
        Args:
            policy_name: Name of the escalation policy
            
        Returns:
            Escalation policy or None if not found
        """
        for policy in self.escalation_policies:
            if policy.name == policy_name:
                return policy
        return None
    
    def should_suppress_alert(self, alert_severity: AlertSeverity, context: Dict[str, Any]) -> bool:
        """
        Check if an alert should be suppressed based on suppression rules
        
        Args:
            alert_severity: Severity of the alert
            context: Context information for suppression evaluation
            
        Returns:
            True if alert should be suppressed, False otherwise
        """
        for rule in self.suppression_rules:
            if self._evaluate_suppression_rule(rule, alert_severity, context):
                return True
        return False
    
    def _evaluate_suppression_rule(self, rule: Dict[str, Any], alert_severity: AlertSeverity, context: Dict[str, Any]) -> bool:
        """
        Evaluate a single suppression rule
        
        Args:
            rule: Suppression rule configuration
            alert_severity: Alert severity
            context: Context for evaluation
            
        Returns:
            True if rule matches and alert should be suppressed
        """
        # Check if severity is in suppressed list
        if alert_severity not in rule.get("suppressed_severities", []):
            return False
        
        # Evaluate conditions (simplified logic - would be more complex in production)
        conditions = rule.get("conditions", {})
        
        for condition_key, condition_value in conditions.items():
            if condition_key in context:
                if context[condition_key] != condition_value:
                    return False
            else:
                return False
        
        return True
    
    def format_notification(self, alert_severity: AlertSeverity, alert_data: Dict[str, Any]) -> Dict[str, str]:
        """
        Format notification message based on alert severity and data
        
        Args:
            alert_severity: Severity of the alert
            alert_data: Alert data for template substitution
            
        Returns:
            Formatted notification with subject and body
        """
        template = self.notification_templates.get(alert_severity, self.notification_templates[AlertSeverity.INFO])
        
        # Default values for template substitution
        default_values = {
            "alert_name": "Unknown Alert",
            "description": "No description available",
            "metric_name": "unknown_metric",
            "current_value": "N/A",
            "threshold_value": "N/A",
            "timestamp": "N/A",
            "dashboard_url": "https://console.aws.amazon.com/cloudwatch/",
            "runbook_url": "https://docs.company.com/runbooks/",
            "incident_response_url": "https://docs.company.com/incident-response/",
            "emergency_contacts": "https://docs.company.com/emergency-contacts/"
        }
        
        # Merge with provided alert data
        template_data = {**default_values, **alert_data}
        
        try:
            formatted_subject = template["subject"].format(**template_data)
            formatted_body = template["body"].format(**template_data)
            
            return {
                "subject": formatted_subject,
                "body": formatted_body
            }
        except KeyError as e:
            # Fallback if template formatting fails
            return {
                "subject": f"Alert: {alert_data.get('alert_name', 'Unknown')}",
                "body": f"Alert triggered: {alert_data}"
            }


# Global alerting configuration instance
ALERTING_CONFIG = AlertingConfiguration()