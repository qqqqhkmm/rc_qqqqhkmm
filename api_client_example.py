"""
API客户端使用示例
"""
import requests
import json

# API服务器地址
API_BASE_URL = "http://localhost:8000"


def test_ad_registration():
    """测试广告系统注册通知"""
    url = f"{API_BASE_URL}/api/v1/notifications/ad-registration"
    data = {
        "ad_system_url": "https://ad-system.example.com/api/callback",
        "user_id": "user_12345",
        "registration_data": {
            "source": "ad_campaign_001",
            "registration_time": "2026-02-17T10:30:00Z"
        },
        "headers": {
            "Authorization": "Bearer ad_system_token_123"
        }
    }
    
    response = requests.post(url, json=data)
    print(f"广告注册通知: {response.status_code}")
    print(json.dumps(response.json(), indent=2, ensure_ascii=False))
    return response.json().get("task_id")


def test_subscription_payment():
    """测试订阅付款通知"""
    url = f"{API_BASE_URL}/api/v1/notifications/subscription-payment"
    data = {
        "crm_system_url": "https://crm.example.com/api/contracts/update",
        "user_id": "user_12345",
        "subscription_id": "sub_67890",
        "contract_data": {
            "contract_id": "contract_001",
            "status": "active",
            "amount": 99.99,
            "currency": "USD",
            "payment_date": "2026-02-17T10:35:00Z"
        },
        "headers": {
            "X-API-Key": "crm_api_key_456"
        }
    }
    
    response = requests.post(url, json=data)
    print(f"\n订阅付款通知: {response.status_code}")
    print(json.dumps(response.json(), indent=2, ensure_ascii=False))
    return response.json().get("task_id")


def test_product_purchase():
    """测试商品购买通知"""
    url = f"{API_BASE_URL}/api/v1/notifications/product-purchase"
    data = {
        "inventory_system_url": "https://inventory.example.com/api/stock/update",
        "order_id": "order_11111",
        "product_items": [
            {"product_id": "prod_001", "quantity": 2},
            {"product_id": "prod_002", "quantity": 1}
        ],
        "headers": {
            "Authorization": "Basic inventory_auth_token"
        }
    }
    
    response = requests.post(url, json=data)
    print(f"\n商品购买通知: {response.status_code}")
    print(json.dumps(response.json(), indent=2, ensure_ascii=False))
    return response.json().get("task_id")


def get_task_status(task_id: int):
    """查询任务状态"""
    url = f"{API_BASE_URL}/api/v1/tasks/{task_id}"
    response = requests.get(url)
    print(f"\n任务 {task_id} 状态: {response.status_code}")
    print(json.dumps(response.json(), indent=2, ensure_ascii=False))


def test_high_qps():
    """测试高QPS场景（批量请求）"""
    import time
    import concurrent.futures
    
    def send_request(i):
        url = f"{API_BASE_URL}/api/v1/notifications/ad-registration"
        data = {
            "ad_system_url": "https://ad-system.example.com/api/callback",
            "user_id": f"user_{i}",
            "registration_data": {"source": f"campaign_{i}"}
        }
        try:
            response = requests.post(url, json=data, timeout=5)
            return response.status_code == 200
        except Exception as e:
            print(f"请求 {i} 失败: {str(e)}")
            return False
    
    print("\n开始高QPS测试（100个并发请求）...")
    start_time = time.time()
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
        results = list(executor.map(send_request, range(100)))
    
    end_time = time.time()
    success_count = sum(results)
    
    print(f"\n测试完成:")
    print(f"  总请求数: 100")
    print(f"  成功数: {success_count}")
    print(f"  失败数: {100 - success_count}")
    print(f"  耗时: {end_time - start_time:.2f}秒")
    print(f"  QPS: {100 / (end_time - start_time):.2f}")


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "high-qps":
        test_high_qps()
    else:
        # 测试各个接口
        task_id1 = test_ad_registration()
        task_id2 = test_subscription_payment()
        task_id3 = test_product_purchase()
        
        # 查询任务状态
        if task_id1:
            import time
            time.sleep(2)
            get_task_status(task_id1)
