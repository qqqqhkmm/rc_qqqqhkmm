"""
消息队列服务 - RocketMQ 版（唯一保留实现）

说明：
- RocketMQ 的消费模型是回调式（PushConsumer），所以不再使用“轮询 dequeue”的 MQTaskProcessor。
- 本服务在启动时会调用 `RocketMQAdapter.start_consumer()`，收到消息后将其落库为 `NotificationTask`，
  后续由 `TaskProcessor` 从数据库异步投递外部 HTTP API。
"""

import logging
from datetime import datetime
from typing import Any, Dict, Optional

import config
from models import NotificationType
from notification_manager import NotificationManager
from mq_rocketmq import RocketMQAdapter

logger = logging.getLogger(__name__)


class MessageQueueService:
    """RocketMQ 消息队列服务（生产 + 消费落库）"""

    def __init__(self):
        self.notification_manager = NotificationManager(max_retries=config.TASK_MAX_RETRIES)
        self.adapter = RocketMQAdapter(
            name_server=config.ROCKETMQ_NAME_SERVER,
            group_name=config.ROCKETMQ_GROUP_NAME,
            topic=config.ROCKETMQ_TOPIC,
            access_key=config.ROCKETMQ_ACCESS_KEY,
            secret_key=config.ROCKETMQ_SECRET_KEY,
        )
        self.topic = config.ROCKETMQ_TOPIC

    def is_available(self) -> bool:
        return self.adapter.is_available()

    def enqueue_notification(
        self,
        notification_type: str,
        target_url: str,
        payload: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        max_retries: int = 5,
        tag: Optional[str] = None,
    ) -> Optional[str]:
        """将通知写入 RocketMQ（上游调用路径）"""
        task_data = {
            "notification_type": notification_type,
            "target_url": target_url,
            "payload": payload,
            "headers": headers,
            "max_retries": max_retries,
            "created_at": datetime.utcnow().isoformat(),
        }
        return self.adapter.enqueue(self.topic, task_data, tag=tag)

    def start_consumer(self, tag: str = "*") -> None:
        """
        启动 RocketMQ 消费者。
        消息到达后：写入数据库（创建 NotificationTask），交由 TaskProcessor 异步投递。
        """

        def handle_message(message_data: Dict[str, Any]) -> bool:
            try:
                notif_type_raw = message_data.get("notification_type")
                target_url = message_data.get("target_url")
                payload = message_data.get("payload")
                headers = message_data.get("headers")
                max_retries = message_data.get("max_retries", config.TASK_MAX_RETRIES)

                if not notif_type_raw or not target_url or payload is None:
                    logger.error(f"RocketMQ消息缺少字段: {message_data}")
                    return False

                notif_type = NotificationType(notif_type_raw)
                task_id = self.notification_manager._create_notification_task(
                    notification_type=notif_type,
                    target_url=target_url,
                    payload=payload,
                    headers=headers,
                    max_retries=max_retries,
                )
                logger.info(f"RocketMQ消息已落库: task_id={task_id}")
                return True
            except Exception as e:
                logger.error(f"RocketMQ消息落库失败: {str(e)}", exc_info=True)
                return False

        self.adapter.start_consumer(callback=handle_message, topic=self.topic, tag=tag)

    def get_queue_length(self) -> int:
        """RocketMQ 需要管理面查询，这里保持接口返回 0。"""
        return 0

    def close(self) -> None:
        self.adapter.close()
