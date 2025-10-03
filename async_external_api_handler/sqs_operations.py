"""
SQS Operations and Message Handler Utilities
"""
import json
import logging
from typing import Dict, Any, Optional, List
import boto3
from botocore.exceptions import ClientError, BotoCoreError
from aws_lambda_powertools import Logger, Metrics
from aws_lambda_powertools.metrics import MetricUnit

from .models.job_request import JobRequest

logger = Logger(service="AsyncExternalApiHandler")
metrics = Metrics(namespace="AsyncExternalApiHandler/SQS", service="AsyncExternalApiHandler")


class SQSMessageHandler:
    """
    Handles SQS message operations for async job processing
    """

    def __init__(self, queue_url: str, region_name: str = "us-east-1"):
        """
        Initialize SQS message handler
        
        Args:
            queue_url: SQS queue URL
            region_name: AWS region name
        """
        self.queue_url = queue_url
        self.sqs_client = boto3.client('sqs', region_name=region_name)
        self.cloudwatch = boto3.client('cloudwatch', region_name=region_name)

    def send_job_request(self, job_request: JobRequest, job_id: str) -> bool:
        """
        Send job request message to SQS queue
        
        Args:
            job_request: JobRequest object to send
            job_id: Unique job identifier
            
        Returns:
            bool: True if message sent successfully, False otherwise
        """
        try:
            message_body = {
                "job_id": job_id,
                "request_data": job_request.model_dump(mode='json'),
                "timestamp": None  # Will be set by the caller if needed
            }

            response = self.sqs_client.send_message(
                QueueUrl=self.queue_url,
                MessageBody=json.dumps(message_body),
                MessageAttributes={
                    'JobId': {
                        'StringValue': job_id,
                        'DataType': 'String'
                    },
                    'MessageType': {
                        'StringValue': 'JobRequest',
                        'DataType': 'String'
                    }
                }
            )

            logger.info(f"Message sent to SQS", extra={
                "job_id": job_id,
                "message_id": response.get('MessageId'),
                "queue_url": self.queue_url
            })

            # Add custom metric
            metrics.add_metric(name="MessagesSent", unit=MetricUnit.Count, value=1)
            
            return True

        except (ClientError, BotoCoreError) as e:
            logger.error(f"Failed to send message to SQS", extra={
                "job_id": job_id,
                "error": str(e),
                "queue_url": self.queue_url
            })
            metrics.add_metric(name="MessageSendErrors", unit=MetricUnit.Count, value=1)
            return False

    def receive_messages(self, max_messages: int = 10, wait_time: int = 20) -> List[Dict[str, Any]]:
        """
        Receive messages from SQS queue
        
        Args:
            max_messages: Maximum number of messages to receive (1-10)
            wait_time: Long polling wait time in seconds
            
        Returns:
            List of message dictionaries
        """
        try:
            response = self.sqs_client.receive_message(
                QueueUrl=self.queue_url,
                MaxNumberOfMessages=min(max_messages, 10),
                WaitTimeSeconds=wait_time,
                MessageAttributeNames=['All'],
                AttributeNames=['All']
            )

            messages = response.get('Messages', [])
            
            if messages:
                logger.info(f"Received {len(messages)} messages from SQS", extra={
                    "queue_url": self.queue_url,
                    "message_count": len(messages)
                })
                metrics.add_metric(name="MessagesReceived", unit=MetricUnit.Count, value=len(messages))

            return messages

        except (ClientError, BotoCoreError) as e:
            logger.error(f"Failed to receive messages from SQS", extra={
                "error": str(e),
                "queue_url": self.queue_url
            })
            metrics.add_metric(name="MessageReceiveErrors", unit=MetricUnit.Count, value=1)
            return []

    def delete_message(self, receipt_handle: str) -> bool:
        """
        Delete processed message from SQS queue
        
        Args:
            receipt_handle: Message receipt handle
            
        Returns:
            bool: True if message deleted successfully, False otherwise
        """
        try:
            self.sqs_client.delete_message(
                QueueUrl=self.queue_url,
                ReceiptHandle=receipt_handle
            )

            logger.info("Message deleted from SQS", extra={
                "queue_url": self.queue_url,
                "receipt_handle": receipt_handle[:20] + "..."  # Truncate for logging
            })

            metrics.add_metric(name="MessagesDeleted", unit=MetricUnit.Count, value=1)
            return True

        except (ClientError, BotoCoreError) as e:
            logger.error(f"Failed to delete message from SQS", extra={
                "error": str(e),
                "queue_url": self.queue_url,
                "receipt_handle": receipt_handle[:20] + "..."
            })
            metrics.add_metric(name="MessageDeleteErrors", unit=MetricUnit.Count, value=1)
            return False

    def get_queue_attributes(self) -> Dict[str, Any]:
        """
        Get queue attributes including message count for monitoring
        
        Returns:
            Dictionary of queue attributes
        """
        try:
            response = self.sqs_client.get_queue_attributes(
                QueueUrl=self.queue_url,
                AttributeNames=[
                    'ApproximateNumberOfMessages',
                    'ApproximateNumberOfMessagesNotVisible',
                    'ApproximateNumberOfMessagesDelayed'
                ]
            )

            attributes = response.get('Attributes', {})
            
            # Convert string values to integers
            for key, value in attributes.items():
                try:
                    attributes[key] = int(value)
                except (ValueError, TypeError):
                    pass

            logger.info("Retrieved queue attributes", extra={
                "queue_url": self.queue_url,
                "attributes": attributes
            })

            # Emit CloudWatch metrics for queue monitoring
            visible_messages = attributes.get('ApproximateNumberOfMessages', 0)
            invisible_messages = attributes.get('ApproximateNumberOfMessagesNotVisible', 0)
            delayed_messages = attributes.get('ApproximateNumberOfMessagesDelayed', 0)

            metrics.add_metric(name="QueueLength", unit=MetricUnit.Count, value=visible_messages)
            metrics.add_metric(name="InvisibleMessages", unit=MetricUnit.Count, value=invisible_messages)
            metrics.add_metric(name="DelayedMessages", unit=MetricUnit.Count, value=delayed_messages)

            return attributes

        except (ClientError, BotoCoreError) as e:
            logger.error(f"Failed to get queue attributes", extra={
                "error": str(e),
                "queue_url": self.queue_url
            })
            return {}

    def publish_queue_metrics(self) -> None:
        """
        Publish custom CloudWatch metrics for queue monitoring
        """
        try:
            attributes = self.get_queue_attributes()
            
            if not attributes:
                return

            # Publish metrics to CloudWatch
            metric_data = []
            
            for metric_name, value in attributes.items():
                if isinstance(value, int):
                    metric_data.append({
                        'MetricName': metric_name,
                        'Value': value,
                        'Unit': 'Count',
                        'Dimensions': [
                            {
                                'Name': 'QueueName',
                                'Value': self.queue_url.split('/')[-1]
                            }
                        ]
                    })

            if metric_data:
                self.cloudwatch.put_metric_data(
                    Namespace='AsyncExternalApiHandler/SQS',
                    MetricData=metric_data
                )

                logger.info(f"Published {len(metric_data)} metrics to CloudWatch", extra={
                    "queue_url": self.queue_url,
                    "metrics_count": len(metric_data)
                })

        except (ClientError, BotoCoreError) as e:
            logger.error(f"Failed to publish queue metrics", extra={
                "error": str(e),
                "queue_url": self.queue_url
            })


class QueueMonitor:
    """
    Monitors SQS queue metrics and provides scaling recommendations
    """

    def __init__(self, queue_url: str, region_name: str = "us-east-1"):
        """
        Initialize queue monitor
        
        Args:
            queue_url: SQS queue URL
            region_name: AWS region name
        """
        self.queue_url = queue_url
        self.sqs_handler = SQSMessageHandler(queue_url, region_name)
        self.cloudwatch = boto3.client('cloudwatch', region_name=region_name)

    def get_scaling_recommendation(self, max_queue_size: int = 1000) -> Dict[str, Any]:
        """
        Get scaling recommendation based on queue metrics
        
        Args:
            max_queue_size: Maximum acceptable queue size
            
        Returns:
            Dictionary with scaling recommendations
        """
        attributes = self.sqs_handler.get_queue_attributes()
        visible_messages = attributes.get('ApproximateNumberOfMessages', 0)
        
        recommendation = {
            'current_queue_size': visible_messages,
            'max_queue_size': max_queue_size,
            'scale_up': False,
            'scale_down': False,
            'recommended_batch_size': 1,
            'recommended_concurrency': 1
        }

        # Determine scaling recommendations
        if visible_messages > max_queue_size:
            recommendation['scale_up'] = True
            recommendation['recommended_batch_size'] = min(10, max(1, visible_messages // 100))
            recommendation['recommended_concurrency'] = min(10, max(1, visible_messages // 500))
        elif visible_messages < max_queue_size * 0.1:
            recommendation['scale_down'] = True
            recommendation['recommended_batch_size'] = 1
            recommendation['recommended_concurrency'] = 1
        else:
            # Normal operation
            recommendation['recommended_batch_size'] = min(5, max(1, visible_messages // 200))
            recommendation['recommended_concurrency'] = min(5, max(1, visible_messages // 1000))

        logger.info("Generated scaling recommendation", extra={
            "queue_url": self.queue_url,
            "recommendation": recommendation
        })

        return recommendation