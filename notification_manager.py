"""
通知管理器 - 业务层接口
"""
import json
import logging
from typing import Dict, Any, Optional
from datetime import datetime
from models import NotificationTask, NotificationType, NotificationStatus
from database import get_db_session

logger = logging.getLogger(__name__)


class NotificationManager:
    """通知管理器，提供业务场景的调用接口"""

    def __init__(self, max_retries: int = 5):
        """
        初始化通知管理器
        :param max_retries: 默认最大重试次数
        """
        self.max_retries = max_retries

    def notify_ad_registration(
        self,
        ad_system_url: str,
        user_id: str,
        registration_data: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None
    ) -> int:
        """
        通知广告系统用户注册成功
        :param ad_system_url: 广告系统的回调URL
        :param user_id: 用户ID
        :param registration_data: 注册相关数据
        :param headers: 可选的请求头（如认证信息）
        :return: 通知任务ID
        """
        payload = {
            "event": "user_registered",
            "user_id": user_id,
            "timestamp": datetime.utcnow().isoformat(),
            **registration_data
        }

        return self._create_notification_task(
            notification_type=NotificationType.AD_REGISTRATION,
            target_url=ad_system_url,
            payload=payload,
            headers=headers
        )

    def notify_subscription_payment(
        self,
        crm_system_url: str,
        user_id: str,
        subscription_id: str,
        contract_data: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None
    ) -> int:
        """
        通知CRM系统订阅付款成功
        :param crm_system_url: CRM系统的回调URL
        :param user_id: 用户ID
        :param subscription_id: 订阅ID
        :param contract_data: 合同相关数据
        :param headers: 可选的请求头（如认证信息）
        :return: 通知任务ID
        """
        payload = {
            "event": "subscription_payment_success",
            "user_id": user_id,
            "subscription_id": subscription_id,
            "timestamp": datetime.utcnow().isoformat(),
            "contract": contract_data
        }

        return self._create_notification_task(
            notification_type=NotificationType.SUBSCRIPTION_PAYMENT,
            target_url=crm_system_url,
            payload=payload,
            headers=headers
        )

    def notify_product_purchase(
        self,
        inventory_system_url: str,
        order_id: str,
        product_items: list[Dict[str, Any]],
        headers: Optional[Dict[str, str]] = None
    ) -> int:
        """
        通知库存系统商品购买成功
        :param inventory_system_url: 库存系统的回调URL
        :param order_id: 订单ID
        :param product_items: 商品列表，每个商品包含product_id和quantity
        :param headers: 可选的请求头（如认证信息）
        :return: 通知任务ID
        """
        payload = {
            "event": "product_purchase_success",
            "order_id": order_id,
            "timestamp": datetime.utcnow().isoformat(),
            "items": product_items
        }

        return self._create_notification_task(
            notification_type=NotificationType.PRODUCT_PURCHASE,
            target_url=inventory_system_url,
            payload=payload,
            headers=headers
        )

    def _create_notification_task(
        self,
        notification_type: NotificationType,
        target_url: str,
        payload: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        max_retries: Optional[int] = None
    ) -> int:
        """
        创建通知任务
        :param notification_type: 通知类型
        :param target_url: 目标URL
        :param payload: 请求体
        :param headers: 请求头
        :param max_retries: 最大重试次数
        :return: 任务ID
        """
        with get_db_session() as session:
            task = NotificationTask(
                notification_type=notification_type,
                target_url=target_url,
                payload=json.dumps(payload, ensure_ascii=False),
                headers=json.dumps(headers, ensure_ascii=False) if headers else None,
                status=NotificationStatus.PENDING,
                max_retries=max_retries or self.max_retries
            )
            session.add(task)
            session.commit()
            task_id = task.id

        logger.info(f"创建通知任务: id={task_id}, type={notification_type}, url={target_url}")
        return task_id

    def get_task_status(self, task_id: int) -> Optional[Dict[str, Any]]:
        """
        获取任务状态
        :param task_id: 任务ID
        :return: 任务状态信息
        """
        with get_db_session() as session:
            task = session.query(NotificationTask).filter_by(id=task_id).first()
            if not task:
                return None

            return {
                "id": task.id,
                "notification_type": task.notification_type.value,
                "status": task.status.value,
                "retry_count": task.retry_count,
                "max_retries": task.max_retries,
                "last_error": task.last_error,
                "created_at": task.created_at.isoformat() if task.created_at else None,
                "processed_at": task.processed_at.isoformat() if task.processed_at else None
            }
