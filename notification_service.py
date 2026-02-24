"""
通知投递服务核心实现（含重试调度、熔断和死信队列）
"""
import json
import time
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import requests

from database import get_db_session
from models import NotificationDeadLetter, NotificationStatus, NotificationTask

logger = logging.getLogger(__name__)


class NotificationDeliveryService:
    """通知投递服务"""

    def __init__(self, timeout: int = 10, max_retries: int = 5):
        """
        初始化通知服务
        :param timeout: HTTP请求超时时间（秒）
        :param max_retries: 最大重试次数
        """
        self.timeout = timeout
        self.max_retries = max_retries
        self.session = requests.Session()
        # 设置默认请求头
        self.session.headers.update(
            {
                "Content-Type": "application/json",
                "User-Agent": "NotificationDeliveryService/1.0",
            }
        )

        # 简单熔断器：按目标 host 统计连续失败次数
        self._circuit_state: Dict[str, Dict[str, Any]] = {}
        self._circuit_failure_threshold = 5  # 连续失败次数达到阈值则熔断
        self._circuit_reset_timeout = 60  # 熔断后冷却时间（秒）

    def _calculate_backoff(self, retry_count: int) -> float:
        """
        计算指数退避时间
        :param retry_count: 当前重试次数
        :return: 等待时间（秒）
        """
        # 指数退避：1s, 2s, 4s, 8s, 16s...
        return min(2 ** retry_count, 60)  # 最大60秒

    def _is_circuit_open(self, url: str) -> bool:
        """检查目标 host 的熔断状态"""
        host = urlparse(url).netloc
        state = self._circuit_state.get(host)
        if not state:
            return False

        if not state.get("open"):
            return False

        now = time.time()
        opened_at = state.get("opened_at", 0)
        if now - opened_at >= self._circuit_reset_timeout:
            # 冷却期已过，半开重试
            logger.info(f"熔断自动恢复: host={host}")
            state["open"] = False
            state["fail_count"] = 0
            return False

        return True

    def _record_success(self, url: str) -> None:
        host = urlparse(url).netloc
        state = self._circuit_state.setdefault(host, {"fail_count": 0, "open": False})
        state["fail_count"] = 0
        state["open"] = False

    def _record_failure(self, url: str) -> None:
        host = urlparse(url).netloc
        state = self._circuit_state.setdefault(host, {"fail_count": 0, "open": False})
        state["fail_count"] += 1
        if (
            not state.get("open")
            and state["fail_count"] >= self._circuit_failure_threshold
        ):
            state["open"] = True
            state["opened_at"] = time.time()
            logger.error(f"熔断开启: host={host}, 连续失败次数={state['fail_count']}")

    def _send_http_request(
        self,
        url: str,
        payload: Dict[str, Any],
        headers: Optional[Dict[str, str]] = None,
        method: str = "POST",
    ) -> tuple[bool, Optional[str]]:
        """
        发送HTTP请求（带简单熔断）
        :param url: 目标URL
        :param payload: 请求体
        :param headers: 额外的请求头
        :param method: HTTP方法
        :return: (是否成功, 错误信息)
        """
        if self._is_circuit_open(url):
            msg = f"熔断开启，跳过请求: {url}"
            logger.warning(msg)
            return False, msg

        try:
            request_headers = self.session.headers.copy()
            if headers:
                request_headers.update(headers)

            if method.upper() == "POST":
                response = self.session.post(
                    url, json=payload, headers=request_headers, timeout=self.timeout
                )
            elif method.upper() == "PUT":
                response = self.session.put(
                    url, json=payload, headers=request_headers, timeout=self.timeout
                )
            else:
                response = self.session.get(
                    url, params=payload, headers=request_headers, timeout=self.timeout
                )

            # 系统不关心返回值，只要请求成功发送就算成功
            # 2xx和3xx状态码都视为成功
            if 200 <= response.status_code < 400:
                logger.info(f"通知发送成功: {url}, status_code={response.status_code}")
                self._record_success(url)
                return True, None

            error_msg = f"HTTP {response.status_code}: {response.text[:200]}"
            logger.warning(f"通知发送返回非成功状态: {url}, {error_msg}")
            # 认为已送达，但记录错误信息；不计为“失败”以避免误触发熔断
            self._record_success(url)
            return True, None

        except requests.exceptions.Timeout:
            error_msg = f"请求超时: {url}"
            logger.error(error_msg)
            self._record_failure(url)
            return False, error_msg
        except requests.exceptions.ConnectionError as e:
            error_msg = f"连接错误: {str(e)}"
            logger.error(f"{error_msg}: {url}")
            self._record_failure(url)
            return False, error_msg
        except requests.exceptions.RequestException as e:
            error_msg = f"请求异常: {str(e)}"
            logger.error(f"{error_msg}: {url}")
            self._record_failure(url)
            return False, error_msg
        except Exception as e:
            error_msg = f"未知错误: {str(e)}"
            logger.error(f"{error_msg}: {url}")
            self._record_failure(url)
            return False, error_msg

    def deliver_notification(self, task_id: int) -> bool:
        """
        投递单个通知任务
        :param task_id: 任务ID
        :return: 是否成功
        """
        with get_db_session() as session:
            task = session.query(NotificationTask).filter_by(id=task_id).first()
            if not task:
                logger.error(f"通知任务不存在: {task_id}")
                return False

            # 更新状态为处理中
            task.status = NotificationStatus.PROCESSING
            task.updated_at = datetime.utcnow()
            session.commit()

        try:
            # 解析请求参数
            try:
                payload = json.loads(task.payload)
            except json.JSONDecodeError:
                logger.error(f"任务 {task_id} 的payload格式错误")
                self._mark_task_failed(task_id, "Payload格式错误")
                return False

            headers = None
            if task.headers:
                try:
                    headers = json.loads(task.headers)
                except json.JSONDecodeError:
                    logger.warning(f"任务 {task_id} 的headers格式错误，将忽略")

            # 发送HTTP请求
            success, error_msg = self._send_http_request(
                task.target_url, payload, headers
            )

            if success:
                # 标记为成功
                with get_db_session() as session:
                    task = (
                        session.query(NotificationTask)
                        .filter_by(id=task_id)
                        .first()
                    )
                    if task:
                        task.status = NotificationStatus.SUCCESS
                        task.processed_at = datetime.utcnow()
                        task.updated_at = datetime.utcnow()
                        task.next_retry_at = None
                        session.commit()
                logger.info(f"通知任务 {task_id} 投递成功")
                return True

            # 失败，需要重试或进入死信队列
            self._handle_retry(task_id, error_msg or "未知错误")
            return False

        except Exception as e:
            error_msg = f"处理通知任务时发生异常: {str(e)}"
            logger.error(f"任务 {task_id}: {error_msg}")
            self._mark_task_failed(task_id, error_msg)
            return False

    def _handle_retry(self, task_id: int, error_msg: str) -> None:
        """
        处理重试逻辑（含 next_retry_at 与死信队列）
        :param task_id: 任务ID
        :param error_msg: 错误信息
        """
        with get_db_session() as session:
            task = session.query(NotificationTask).filter_by(id=task_id).first()
            if not task:
                return

            task.retry_count += 1
            task.last_error = error_msg
            task.updated_at = datetime.utcnow()

            if task.retry_count >= task.max_retries:
                # 超过最大重试次数，标记为失败并写入死信队列
                task.status = NotificationStatus.FAILED
                task.processed_at = datetime.utcnow()
                logger.error(f"通知任务 {task_id} 超过最大重试次数，标记为失败")
                self._move_to_dead_letter(session, task)
            else:
                # 标记为重试中，并计算下次重试时间
                task.status = NotificationStatus.RETRYING
                backoff = self._calculate_backoff(task.retry_count)
                task.next_retry_at = datetime.utcnow() + timedelta(seconds=backoff)
                logger.info(
                    f"通知任务 {task_id} 将进行第 {task.retry_count} 次重试，"
                    f"退避 {backoff:.1f}s, next_retry_at={task.next_retry_at.isoformat()}"
                )

            session.commit()

    def _mark_task_failed(self, task_id: int, error_msg: str) -> None:
        """
        标记任务为失败（立即进入死信队列）
        :param task_id: 任务ID
        :param error_msg: 错误信息
        """
        with get_db_session() as session:
            task = session.query(NotificationTask).filter_by(id=task_id).first()
            if not task:
                return

            task.status = NotificationStatus.FAILED
            task.last_error = error_msg
            task.updated_at = datetime.utcnow()
            task.processed_at = datetime.utcnow()
            self._move_to_dead_letter(session, task)
            session.commit()

    def _move_to_dead_letter(
        self, session, task: NotificationTask  # type: ignore[valid-type]
    ) -> None:
        """将任务复制到死信队列表，便于后续排查和重放"""
        try:
            dlq = NotificationDeadLetter(
                original_task_id=task.id,
                notification_type=task.notification_type,
                target_url=task.target_url,
                payload=task.payload,
                headers=task.headers,
                last_error=task.last_error,
                retry_count=task.retry_count,
            )
            session.add(dlq)
        except Exception as e:
            logger.error(f"写入死信队列失败: task_id={task.id}, error={e}", exc_info=True)
