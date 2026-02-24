"""
RocketMQ Consumer 独立服务入口

职责：
- 启动 RocketMQ consumer，从 Topic 读取消息
- 将消息写入数据库为 NotificationTask（通过 MessageQueueService.start_consumer 内部回调实现）

可以水平扩展为多个实例（同一 group_name 下多个 consumer 实例）。
"""

import logging
import signal
import sys
import time

from database import init_db
from mq_service import MessageQueueService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    init_db()
    logger.info("RocketMQ Consumer 服务启动中...")

    mq_service = MessageQueueService()
    mq_service.start_consumer()

    logger.info("RocketMQ Consumer 已启动，等待消息...")

    stop = False

    def handle_signal(signum, frame):
        nonlocal stop
        logger.info(f"收到退出信号: {signum}")
        stop = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        while not stop:
            time.sleep(1)
    finally:
        logger.info("RocketMQ Consumer 正在关闭...")
        mq_service.close()
        logger.info("RocketMQ Consumer 已退出")


if __name__ == "__main__":
    main()

