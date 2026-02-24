"""
HTTP API服务器（集成消息队列版本）- 适用于高QPS场景
"""
import logging
from typing import Optional, Dict, Any, List
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, HttpUrl
from contextlib import asynccontextmanager
import uvicorn

from mq_service import MessageQueueService
from task_processor import TaskProcessor
from database import get_db_session, init_db
from notification_manager import NotificationManager
from models import NotificationStatus, NotificationTask
import config

logger = logging.getLogger(__name__)

# 全局变量（API 进程只负责 HTTP + 生产消息）
mq_service: Optional[MessageQueueService] = None
notification_manager: Optional[NotificationManager] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理"""
    global mq_service, notification_manager
    
    # 启动时初始化
    logger.info("初始化数据库...")
    init_db()
    
    logger.info("初始化消息队列服务 (RocketMQ producer)...")
    mq_service = MessageQueueService()
    
    notification_manager = NotificationManager(max_retries=5)
    
    yield
    
    # 关闭时清理
    if mq_service:
        mq_service.close()


# 创建FastAPI应用
app = FastAPI(
    title="通知投递系统API",
    description="高并发通知投递系统API接口（使用消息队列）",
    version="2.0.0",
    lifespan=lifespan
)

# 添加CORS中间件
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==================== 请求模型 ====================

class AdRegistrationRequest(BaseModel):
    """广告系统注册通知请求"""
    ad_system_url: HttpUrl = Field(..., description="广告系统的回调URL")
    user_id: str = Field(..., description="用户ID")
    registration_data: Dict[str, Any] = Field(default_factory=dict, description="注册相关数据")
    headers: Optional[Dict[str, str]] = Field(None, description="可选的请求头")


class SubscriptionPaymentRequest(BaseModel):
    """订阅付款通知请求"""
    crm_system_url: HttpUrl = Field(..., description="CRM系统的回调URL")
    user_id: str = Field(..., description="用户ID")
    subscription_id: str = Field(..., description="订阅ID")
    contract_data: Dict[str, Any] = Field(..., description="合同相关数据")
    headers: Optional[Dict[str, str]] = Field(None, description="可选的请求头")


class ProductPurchaseRequest(BaseModel):
    """商品购买通知请求"""
    inventory_system_url: HttpUrl = Field(..., description="库存系统的回调URL")
    order_id: str = Field(..., description="订单ID")
    product_items: List[Dict[str, Any]] = Field(..., description="商品列表")
    headers: Optional[Dict[str, str]] = Field(None, description="可选的请求头")


# ==================== 响应模型 ====================

class NotificationResponse(BaseModel):
    """通知响应"""
    success: bool
    task_id: Optional[str] = None
    message: str
    use_mq: bool = Field(False, description="是否使用消息队列")


class QueueStatusResponse(BaseModel):
    """队列状态响应"""
    queue_length: int
    mq_available: bool


class MetricsResponse(BaseModel):
    """简单监控指标响应"""

    tasks_total: int
    tasks_by_status: Dict[str, int]
    mq_available: bool


# ==================== API端点 ====================

@app.get("/")
async def root():
    """根路径"""
    return {"status": "ok", "message": "通知投递系统API服务运行中（MQ版本）"}


@app.get("/health")
async def health_check():
    """健康检查"""
    mq_available = mq_service.is_available() if mq_service else False
    return {
        "status": "ok",
        "mq_available": mq_available
    }


@app.get("/api/v1/queue/status", response_model=QueueStatusResponse)
async def get_queue_status():
    """获取队列状态"""
    if not mq_service:
        return QueueStatusResponse(queue_length=0, mq_available=False)
    
    return QueueStatusResponse(
        queue_length=mq_service.get_queue_length(),
        mq_available=mq_service.is_available()
    )


@app.get("/metrics", response_model=MetricsResponse)
async def metrics():
    """简单监控接口：任务数量和MQ可用性"""
    with get_db_session() as session:
        total = session.query(NotificationTask).count()
        by_status: Dict[str, int] = {}
        for status in NotificationStatus:
            count = (
                session.query(NotificationTask)
                .filter(NotificationTask.status == status)
                .count()
            )
            by_status[status.value] = count

    mq_available = mq_service.is_available() if mq_service else False
    return MetricsResponse(
        tasks_total=total,
        tasks_by_status=by_status,
        mq_available=mq_available,
    )


@app.post("/api/v1/notifications/ad-registration", response_model=NotificationResponse)
async def notify_ad_registration(request: AdRegistrationRequest):
    """通知广告系统用户注册成功（使用消息队列）"""
    try:
        from datetime import datetime
        
        payload = {
            "event": "user_registered",
            "user_id": request.user_id,
            "timestamp": datetime.utcnow().isoformat(),
            **request.registration_data
        }
        
        task_id = mq_service.enqueue_notification(
            notification_type="ad_registration",
            target_url=str(request.ad_system_url),
            payload=payload,
            headers=request.headers
        )
        
        if task_id:
            return NotificationResponse(
                success=True,
                task_id=task_id,
                message="通知任务已加入队列",
                use_mq=True
            )
        else:
            raise HTTPException(status_code=500, detail="加入队列失败")
    except Exception as e:
        logger.error(f"创建广告注册通知失败: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"创建通知任务失败: {str(e)}")


@app.post("/api/v1/notifications/subscription-payment", response_model=NotificationResponse)
async def notify_subscription_payment(request: SubscriptionPaymentRequest):
    """通知CRM系统订阅付款成功（使用消息队列）"""
    try:
        from datetime import datetime
        
        payload = {
            "event": "subscription_payment_success",
            "user_id": request.user_id,
            "subscription_id": request.subscription_id,
            "timestamp": datetime.utcnow().isoformat(),
            "contract": request.contract_data
        }
        
        task_id = mq_service.enqueue_notification(
            notification_type="subscription_payment",
            target_url=str(request.crm_system_url),
            payload=payload,
            headers=request.headers
        )
        
        if task_id:
            return NotificationResponse(
                success=True,
                task_id=task_id,
                message="通知任务已加入队列",
                use_mq=True
            )
        else:
            raise HTTPException(status_code=500, detail="加入队列失败")
    except Exception as e:
        logger.error(f"创建订阅付款通知失败: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"创建通知任务失败: {str(e)}")


@app.post("/api/v1/notifications/product-purchase", response_model=NotificationResponse)
async def notify_product_purchase(request: ProductPurchaseRequest):
    """通知库存系统商品购买成功（使用消息队列）"""
    try:
        from datetime import datetime
        
        payload = {
            "event": "product_purchase_success",
            "order_id": request.order_id,
            "timestamp": datetime.utcnow().isoformat(),
            "items": request.product_items
        }
        
        task_id = mq_service.enqueue_notification(
            notification_type="product_purchase",
            target_url=str(request.inventory_system_url),
            payload=payload,
            headers=request.headers
        )
        
        if task_id:
            return NotificationResponse(
                success=True,
                task_id=task_id,
                message="通知任务已加入队列",
                use_mq=True
            )
        else:
            raise HTTPException(status_code=500, detail="加入队列失败")
    except Exception as e:
        logger.error(f"创建商品购买通知失败: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"创建通知任务失败: {str(e)}")


@app.get("/api/v1/tasks/{task_id}")
async def get_task_status(task_id: int):
    """查询通知任务状态"""
    status = notification_manager.get_task_status(task_id)
    if not status:
        raise HTTPException(status_code=404, detail=f"任务 {task_id} 不存在")
    return status


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    uvicorn.run(
        "api_server:app",
        host=config.API_HOST,
        port=config.API_PORT,
        reload=True,
        workers=config.API_WORKERS
    )
