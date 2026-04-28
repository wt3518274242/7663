#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
测试重连逻辑的测试脚本
用于验证修复后的重连机制是否正确工作
"""

import asyncio
import sys
from unittest.mock import Mock, AsyncMock, patch, MagicMock

# 添加项目路径
sys.path.insert(0, 'e:\\7663')

import aredis
from aredis.exceptions import ConnectionError, TimeoutError


class AsyncMock(Mock):
    """异步 Mock 类"""
    def __init__(self, *args, **kwargs):
        self._loop = kwargs.pop('loop', None)
        super().__init__(*args, **kwargs)

    def __await__(self):
        future = asyncio.Future(loop=self._loop)
        future.set_result(self)
        result = yield from future
        return result

    @staticmethod
    def pack_response(response, *, loop):
        future = asyncio.Future(loop=loop)
        future.set_result(response)
        return future


async def test_connect_retry_logic():
    """测试连接重试逻辑"""
    print("测试连接重试逻辑...")
    
    from aredis.connection import BaseConnection
    
    # 创建一个模拟的连接类
    call_count = [0]
    
    class MockConnection(BaseConnection):
        async def _connect(self):
            call_count[0] += 1
            print(f"  第 {call_count[0]} 次尝试连接")
            if call_count[0] <= 2:
                # 前两次失败
                raise ConnectionError("模拟连接失败")
            # 第三次成功
            self._reader = Mock()
            self._writer = Mock()
    
    # 测试: connect_retry_attempts=2, 应该在第3次成功
    conn = MockConnection(
        connect_retry_attempts=2,
        connect_retry_delay=0.01  # 短延迟用于测试
    )
    
    try:
        await conn.connect()
        print(f"  OK 连接成功，总共尝试了 {call_count[0]} 次")
        assert call_count[0] == 3, f"期望 3 次尝试，实际 {call_count[0]} 次"
    except ConnectionError as e:
        print(f"  FAIL 连接失败: {e}")
        return False
    
    return True


async def test_execute_command_retry_logic():
    """测试命令执行重试逻辑"""
    print("\n测试命令执行重试逻辑...")
    
    call_count = [0]
    
    # 创建一个模拟的连接池
    class MockConnection:
        def __init__(self):
            self.retry_on_timeout = True
            self.awaiting_response = False
            self.pid = 0
            
        async def send_command(self, *args):
            call_count[0] += 1
            print(f"  第 {call_count[0]} 次尝试发送命令")
            if call_count[0] <= 2:
                raise ConnectionError("模拟发送失败")
            
        async def read_response(self):
            return b'OK'
        
        def disconnect(self):
            pass
    
    class MockConnectionPool:
        def get_connection(self):
            return MockConnection()
        
        def release(self, connection):
            pass
    
    # 创建客户端并注入模拟连接池
    client = aredis.StrictRedis(
        max_retries=2,
        retry_delay=0.01
    )
    client.connection_pool = MockConnectionPool()
    
    try:
        result = await client.execute_command('PING')
        print(f"  OK 命令执行成功，总共尝试了 {call_count[0]} 次")
        assert call_count[0] == 3, f"期望 3 次尝试，实际 {call_count[0]} 次"
    except ConnectionError as e:
        print(f"  FAIL 命令执行失败: {e}")
        return False
    
    return True


async def test_no_retry_by_default():
    """测试默认情况下不重试"""
    print("\n测试默认情况下不重试（向后兼容）...")
    
    call_count = [0]
    
    class MockConnection:
        def __init__(self):
            self.retry_on_timeout = False
            self.awaiting_response = False
            self.pid = 0
            
        async def send_command(self, *args):
            call_count[0] += 1
            print(f"  第 {call_count[0]} 次尝试发送命令")
            raise ConnectionError("模拟发送失败")
            
        async def read_response(self):
            return b'OK'
        
        def disconnect(self):
            pass
    
    class MockConnectionPool:
        def get_connection(self):
            return MockConnection()
        
        def release(self, connection):
            pass
    
    # 默认 max_retries=0，应该只尝试一次
    client = aredis.StrictRedis()  # 默认参数
    client.connection_pool = MockConnectionPool()
    
    try:
        await client.execute_command('PING')
        print("  FAIL 不应该成功")
        return False
    except ConnectionError:
        print(f"  OK 正确地在第 {call_count[0]} 次尝试后抛出异常")
        assert call_count[0] == 1, f"期望 1 次尝试，实际 {call_count[0]} 次"
        return True


async def test_timeout_retry_without_flag():
    """测试 TimeoutError 在没有 retry_on_timeout 时不重试"""
    print("\n测试 TimeoutError 在没有 retry_on_timeout 时不重试...")
    
    call_count = [0]
    
    class MockConnection:
        def __init__(self):
            self.retry_on_timeout = False  # 关键：不重试超时
            self.awaiting_response = False
            self.pid = 0
            
        async def send_command(self, *args):
            call_count[0] += 1
            print(f"  第 {call_count[0]} 次尝试发送命令")
            raise TimeoutError("模拟超时")
            
        async def read_response(self):
            return b'OK'
        
        def disconnect(self):
            pass
    
    class MockConnectionPool:
        def get_connection(self):
            return MockConnection()
        
        def release(self, connection):
            pass
    
    client = aredis.StrictRedis(
        max_retries=3,  # 即使设置了重试次数
        retry_delay=0.01
    )
    client.connection_pool = MockConnectionPool()
    
    try:
        await client.execute_command('PING')
        print("  FAIL 不应该成功")
        return False
    except TimeoutError:
        print(f"  OK 正确地在第 {call_count[0]} 次尝试后抛出 TimeoutError（因为 retry_on_timeout=False）")
        assert call_count[0] == 1, f"期望 1 次尝试，实际 {call_count[0]} 次"
        return True


async def main():
    """运行所有测试"""
    print("=" * 60)
    print("测试 aredis 重连逻辑修复")
    print("=" * 60)
    
    all_passed = True
    
    # 测试 1: 连接重试逻辑
    if not await test_connect_retry_logic():
        all_passed = False
    
    # 测试 2: 命令执行重试逻辑
    if not await test_execute_command_retry_logic():
        all_passed = False
    
    # 测试 3: 默认情况下不重试（向后兼容）
    if not await test_no_retry_by_default():
        all_passed = False
    
    # 测试 4: TimeoutError 在没有 retry_on_timeout 时不重试
    if not await test_timeout_retry_without_flag():
        all_passed = False
    
    print("\n" + "=" * 60)
    if all_passed:
        print("OK 所有测试通过！")
    else:
        print("FAIL 部分测试失败")
    print("=" * 60)
    
    return all_passed


if __name__ == '__main__':
    success = asyncio.run(main())
    sys.exit(0 if success else 1)
