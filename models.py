"""
通知任务数据模型
"""
from datetime import datetime
from enum import Enum
from typing import Optional
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Text, Enum as SQLEnum
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

Base = declarative_base()


class NotificationStatus(str, Enum):
    """通知状态枚举"""
    PENDING = "pending"  # 待处理
    PROCESSING = "processing"  # 处理中
    SUCCESS = "success"  # 成功
    FAILED = "failed"  # 失败
    RETRYING = "retrying"  # 重试中


class NotificationType(str, Enum):
    """通知类型枚举"""
    AD_REGISTRATION = "ad_registration"  # 广告系统注册通知
    SUBSCRIPTION_PAYMENT = "subscription_payment"  # 订阅付款通知
    PRODUCT_PURCHASE = "product_purchase"  # 商品购买通知


class NotificationTask(Base):
    """通知任务模型"""
    __tablename__ = "notification_tasks"

    id = Column(Integer, primary_key=True, autoincrement=True)
    notification_type = Column(SQLEnum(NotificationType), nullable=False, index=True)
    target_url = Column(String(512), nullable=False)
    payload = Column(Text, nullable=False)  # JSON格式的请求体
    headers = Column(Text, nullable=True)  # JSON格式的请求头
    status = Column(SQLEnum(NotificationStatus), default=NotificationStatus.PENDING, index=True)
    retry_count = Column(Integer, default=0)
    max_retries = Column(Integer, default=5)
    last_error = Column(Text, nullable=True)
    # 下次重试时间，用于任务调度与退避控制
    next_retry_at = Column(DateTime, nullable=True, index=True)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    processed_at = Column(DateTime, nullable=True)

    def __repr__(self):
        return f"<NotificationTask(id={self.id}, type={self.notification_type}, status={self.status})>"


class NotificationDeadLetter(Base):
    """失败通知死信队列（DLQ），用于记录超过最大重试次数仍失败的任务"""

    __tablename__ = "notification_dead_letters"

    id = Column(Integer, primary_key=True, autoincrement=True)
    original_task_id = Column(Integer, index=True, nullable=True)
    notification_type = Column(SQLEnum(NotificationType), nullable=False, index=True)
    target_url = Column(String(512), nullable=False)
    payload = Column(Text, nullable=False)  # JSON格式的请求体
    headers = Column(Text, nullable=True)  # JSON格式的请求头
    last_error = Column(Text, nullable=True)
    retry_count = Column(Integer, default=0)
    failed_at = Column(DateTime, default=datetime.utcnow, index=True)
    created_at = Column(DateTime, default=datetime.utcnow)
