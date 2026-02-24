#!/bin/bash

# 启动脚本（仅 RocketMQ 版）

echo "通知投递系统启动脚本"
echo "===================="
echo ""
echo "1) 启动 HTTP API 服务 (api_server)"
echo "2) 启动 RocketMQ Consumer 服务 (rocketmq_consumer_service)"
echo "3) 启动 TaskProcessor 服务 (task_processor_service)"
echo "4) 一次性启动以上全部（前台多进程，仅用于本地开发）"
echo ""

read -p "请选择要启动的服务 (1-4): " choice

case "$choice" in
  1)
    echo "启动 HTTP API 服务..."
    python api_server.py
    ;;
  2)
    echo "启动 RocketMQ Consumer 服务..."
    python rocketmq_consumer_service.py
    ;;
  3)
    echo "启动 TaskProcessor 服务..."
    python task_processor_service.py
    ;;
  4)
    echo "依次启动全部服务（按 Ctrl+C 结束）..."
    python api_server.py &
    API_PID=$!
    python rocketmq_consumer_service.py &
    CONSUMER_PID=$!
    python task_processor_service.py &
    PROCESSOR_PID=$!
    wait $API_PID $CONSUMER_PID $PROCESSOR_PID
    ;;
  *)
    echo "无效选项"
    exit 1
    ;;
esac
