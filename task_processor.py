"""
后台任务处理器 - 异步处理通知任务（含 next_retry_at 调度）
"""

import logging
import threading
import time
from datetime import datetime
from typing import List

from sqlalchemy import or_

from database import get_db_session
from models import NotificationStatus, NotificationTask
from notification_service import NotificationDeliveryService

logger = logging.getLogger(__name__)


class TaskProcessor:
    """任务处理器，负责从数据库获取待处理任务并投递"""

    def __init__(
        self,
        batch_size: int = 10,
        poll_interval: int = 5,
        max_retries: int = 5,
        timeout: int = 10,
    ):
        """
        初始化任务处理器
        :param batch_size: 每次处理的任务数量
        :param poll_interval: 轮询间隔（秒）
        :param max_retries: 最大重试次数
        :param timeout: HTTP请求超时时间
        """
        self.batch_size = batch_size
        self.poll_interval = poll_interval
        self.delivery_service = NotificationDeliveryService(
            timeout=timeout, max_retries=max_retries
        )
        self.running = False
        self.thread = None

    def start(self):
        """启动任务处理器"""
        if self.running:
            logger.warning("任务处理器已在运行")
            return

        self.running = True
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        logger.info("任务处理器已启动")

    def stop(self):
        """停止任务处理器"""
        self.running = False
        if self.thread:
            self.thread.join(timeout=10)
        logger.info("任务处理器已停止")

    def _run(self):
        """主循环"""
        while self.running:
            try:
                self._process_due_tasks()
            except Exception as e:
                logger.error(f"任务处理器发生错误: {str(e)}", exc_info=True)

            # 等待指定时间后继续
            time.sleep(self.poll_interval)

    def _process_due_tasks(self):
        """处理到期的任务（包含 pending / retrying）"""
        now = datetime.utcnow()
        with get_db_session() as session:
            tasks: List[NotificationTask] = (
                session.query(NotificationTask)
                .filter(
                    NotificationTask.status.in_(
                        [NotificationStatus.PENDING, NotificationStatus.RETRYING]
                    ),
                    or_(
                        NotificationTask.next_retry_at.is_(None),
                        NotificationTask.next_retry_at <= now,
                    ),
                )
                .order_by(NotificationTask.created_at.asc())
                .limit(self.batch_size)
                .all()
            )

            for task in tasks:
                try:
                    self.delivery_service.deliver_notification(task.id)
                except Exception as e:
                    logger.error(f"处理任务 {task.id} 时发生异常: {str(e)}", exc_info=True)

    def process_task_now(self, task_id: int) -> bool:
        """
        立即处理指定任务（用于手动触发或测试）
        :param task_id: 任务ID
        :return: 是否成功
        """
        return self.delivery_service.deliver_notification(task_id)
