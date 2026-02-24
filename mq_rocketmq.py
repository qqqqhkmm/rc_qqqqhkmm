"""
RocketMQ适配器实现
"""
import json
import logging
from typing import Dict, Any, Optional

logger = logging.getLogger(__name__)

try:
    # RocketMQ Python客户端有多种实现，这里使用通用接口
    # 实际使用时需要根据具体的客户端库调整
    # 常见的有: rocketmq-client-python, rocketmq-python
    try:
        from rocketmq.client import Producer, Message, PushConsumer, ConsumeStatus
    except ImportError:
        try:
            from rocketmq import Producer, Message, PushConsumer, ConsumeStatus
        except ImportError:
            raise ImportError("RocketMQ客户端未安装")
    ROCKETMQ_AVAILABLE = True
except ImportError:
    ROCKETMQ_AVAILABLE = False
    logger.warning("RocketMQ客户端未安装，请运行: pip install rocketmq-client-python")


class RocketMQAdapter:
    """RocketMQ消息队列适配器"""

    def __init__(
        self,
        name_server: str = "localhost:9876",
        group_name: str = "notification_group",
        topic: str = "notification_topic",
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None
    ):
        """
        初始化RocketMQ适配器
        :param name_server: NameServer地址
        :param group_name: 消费者组名称
        :param topic: 主题名称
        :param access_key: 访问密钥（如果使用ACL）
        :param secret_key: 密钥（如果使用ACL）
        """
        if not ROCKETMQ_AVAILABLE:
            raise ImportError("RocketMQ客户端未安装")

        self.name_server = name_server
        self.group_name = group_name
        self.topic = topic
        self.access_key = access_key
        self.secret_key = secret_key
        
        self.producer: Optional[Producer] = None
        self.consumer: Optional[PushConsumer] = None
        self._available = False
        
        self._init_producer()

    def _init_producer(self):
        """初始化生产者"""
        try:
            self.producer = Producer(
                group_id=f"{self.group_name}_producer",
                name_server=self.name_server
            )
            if self.access_key and self.secret_key:
                self.producer.set_session_credentials(
                    self.access_key,
                    self.secret_key,
                    ""
                )
            self.producer.start()
            self._available = True
            logger.info(f"RocketMQ生产者初始化成功: {self.name_server}")
        except Exception as e:
            logger.error(f"RocketMQ生产者初始化失败: {str(e)}", exc_info=True)
            self._available = False

    def is_available(self) -> bool:
        """检查RocketMQ是否可用"""
        if not self.producer:
            return False
        try:
            # 简单检查：尝试创建一个测试消息
            return self._available
        except Exception:
            return False

    def enqueue(
        self,
        topic: str,
        message: Dict[str, Any],
        delay_level: int = 0,
        tag: Optional[str] = None,
        **kwargs
    ) -> Optional[str]:
        """
        将消息发送到RocketMQ
        :param topic: 主题名称
        :param message: 消息内容
        :param delay_level: 延迟级别（0-18，0表示不延迟）
        :param tag: 消息标签（用于过滤）
        :param kwargs: 其他参数
        :return: 消息ID
        """
        if not self.is_available():
            logger.error("RocketMQ生产者不可用")
            return None

        try:
            message_body = json.dumps(message, ensure_ascii=False).encode('utf-8')
            msg = Message(
                topic=topic,
                body=message_body,
                tag=tag or ""
            )
            
            if delay_level > 0:
                msg.set_delay_time_level(delay_level)
            
            result = self.producer.send_sync(msg)
            if result and hasattr(result, 'msg_id'):
                msg_id = result.msg_id
                logger.info(f"消息已发送到RocketMQ: topic={topic}, msg_id={msg_id}")
                return msg_id
            return None
        except Exception as e:
            logger.error(f"发送消息到RocketMQ失败: {str(e)}", exc_info=True)
            return None

    def dequeue(
        self,
        topic: str,
        timeout: int = 5,
        tag: str = "*",
        **kwargs
    ) -> Optional[Dict[str, Any]]:
        """
        从RocketMQ消费消息（需要先启动消费者）
        :param topic: 主题名称
        :param timeout: 超时时间（秒）
        :param tag: 消息标签过滤（*表示所有）
        :param kwargs: 其他参数
        :return: 消息内容或None
        """
        # RocketMQ使用回调方式消费，这里返回None
        # 实际消费逻辑在start_consumer中实现
        logger.warning("RocketMQ使用回调方式消费，请使用start_consumer方法")
        return None

    def start_consumer(
        self,
        callback,
        topic: Optional[str] = None,
        tag: str = "*"
    ):
        """
        启动消费者（RocketMQ使用回调方式）
        :param callback: 消息处理回调函数，接收Message对象，返回ConsumeStatus
        :param topic: 主题名称（默认使用初始化时的topic）
        :param tag: 消息标签过滤
        """
        if not ROCKETMQ_AVAILABLE:
            logger.error("RocketMQ客户端未安装")
            return

        try:
            if not self.consumer:
                self.consumer = PushConsumer(
                    group_id=self.group_name,
                    name_server=self.name_server
                )
                if self.access_key and self.secret_key:
                    self.consumer.set_session_credentials(
                        self.access_key,
                        self.secret_key,
                        ""
                    )
            
            consume_topic = topic or self.topic
            
            def message_handler(msg):
                try:
                    message_data = json.loads(msg.body.decode('utf-8'))
                    result = callback(message_data)
                    return ConsumeStatus.CONSUME_SUCCESS if result else ConsumeStatus.RECONSUME_LATER
                except Exception as e:
                    logger.error(f"处理消息失败: {str(e)}", exc_info=True)
                    return ConsumeStatus.RECONSUME_LATER
            
            self.consumer.subscribe(consume_topic, tag)
            self.consumer.register_message_listener(message_handler)
            self.consumer.start()
            logger.info(f"RocketMQ消费者已启动: topic={consume_topic}, tag={tag}")
        except Exception as e:
            logger.error(f"启动RocketMQ消费者失败: {str(e)}", exc_info=True)

    def get_queue_length(self, topic: str) -> int:
        """获取队列长度（RocketMQ需要通过管理API查询）"""
        # RocketMQ不直接支持查询队列长度，需要通过管理工具或API
        # 这里返回0，实际应该调用RocketMQ管理API
        logger.warning("RocketMQ队列长度查询需要管理API支持")
        return 0

    def close(self):
        """关闭连接"""
        try:
            if self.producer:
                self.producer.shutdown()
            if self.consumer:
                self.consumer.shutdown()
            logger.info("RocketMQ连接已关闭")
        except Exception as e:
            logger.error(f"关闭RocketMQ连接失败: {str(e)}")
