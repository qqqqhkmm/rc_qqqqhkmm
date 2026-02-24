"""
TaskProcessor 独立服务入口

职责：
- 轮询数据库中的 NotificationTask（pending / retrying）
- 调用 NotificationDeliveryService 异步投递外部 HTTP 接口

可以水平扩展为多个实例，利用数据库状态字段进行协作。
"""

import logging
import signal
import time

from database import init_db
from task_processor import TaskProcessor
import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    init_db()
    logger.info("TaskProcessor 服务启动中...")

    processor = TaskProcessor(
        batch_size=config.TASK_BATCH_SIZE,
        poll_interval=config.TASK_POLL_INTERVAL,
        max_retries=config.TASK_MAX_RETRIES,
        timeout=config.TASK_TIMEOUT,
    )
    processor.start()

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
        logger.info("TaskProcessor 正在关闭...")
        processor.stop()
        logger.info("TaskProcessor 已退出")


if __name__ == "__main__":
    main()

