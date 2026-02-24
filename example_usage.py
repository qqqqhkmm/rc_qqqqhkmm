"""
使用示例
"""
import logging
import time
from database import init_db
from notification_manager import NotificationManager
from task_processor import TaskProcessor

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)


def main():
    # 初始化数据库
    init_db()
    logger.info("数据库初始化完成")

    # 创建通知管理器
    notification_manager = NotificationManager(max_retries=5)

    # 创建并启动任务处理器
    processor = TaskProcessor(
        batch_size=10,
        poll_interval=5,
        max_retries=5,
        timeout=10
    )
    processor.start()

    try:
        # 示例1: 用户通过第三方广告系统引流并成功注册后，通知对应的广告系统
        logger.info("示例1: 通知广告系统用户注册成功")
        task_id1 = notification_manager.notify_ad_registration(
            ad_system_url="https://ad-system.example.com/api/callback",
            user_id="user_12345",
            registration_data={
                "source": "ad_campaign_001",
                "registration_time": "2026-02-17T10:30:00Z"
            },
            headers={
                "Authorization": "Bearer ad_system_token_123"
            }
        )
        logger.info(f"创建通知任务: {task_id1}")

        # 示例2: 用户订阅付款成功后，通知CRM系统更改Contract状态
        logger.info("示例2: 通知CRM系统订阅付款成功")
        task_id2 = notification_manager.notify_subscription_payment(
            crm_system_url="https://crm.example.com/api/contracts/update",
            user_id="user_12345",
            subscription_id="sub_67890",
            contract_data={
                "contract_id": "contract_001",
                "status": "active",
                "amount": 99.99,
                "currency": "USD",
                "payment_date": "2026-02-17T10:35:00Z"
            },
            headers={
                "X-API-Key": "crm_api_key_456"
            }
        )
        logger.info(f"创建通知任务: {task_id2}")

        # 示例3: 用户购买商品成功后，通知库存系统进行库存变更
        logger.info("示例3: 通知库存系统商品购买成功")
        task_id3 = notification_manager.notify_product_purchase(
            inventory_system_url="https://inventory.example.com/api/stock/update",
            order_id="order_11111",
            product_items=[
                {"product_id": "prod_001", "quantity": 2},
                {"product_id": "prod_002", "quantity": 1}
            ],
            headers={
                "Authorization": "Basic inventory_auth_token"
            }
        )
        logger.info(f"创建通知任务: {task_id3}")

        # 等待任务处理
        logger.info("等待任务处理...")
        time.sleep(2)

        # 查询任务状态
        for task_id in [task_id1, task_id2, task_id3]:
            status = notification_manager.get_task_status(task_id)
            if status:
                logger.info(f"任务 {task_id} 状态: {status}")

        # 保持运行一段时间以便观察处理结果
        logger.info("任务处理器运行中，按Ctrl+C停止...")
        time.sleep(30)

    except KeyboardInterrupt:
        logger.info("收到停止信号")
    finally:
        processor.stop()
        logger.info("程序结束")


if __name__ == "__main__":
    main()
