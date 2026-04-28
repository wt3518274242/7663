#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
最小必要测试样例，验证重连逻辑修复
"""

import asyncio
import sys
from unittest.mock import Mock, MagicMock, AsyncMock

# 添加项目路径
sys.path.insert(0, 'e:\\7663')

import aredis
from aredis.exceptions import ConnectionError, TimeoutError, WatchError


class ReadCounter:
    """用于跟踪读取次数的辅助类"""
    def __init__(self, fail_after=2):
        self.count = 0
        self.fail_after = fail_after
    
    async def parse_response(self, connection, cmd, **options):
        self.count += 1
        if self.count > self.fail_after:
            raise ConnectionError("模拟连接错误")
        return b'OK'


async def test_node_commands_read_partial_failure():
    """
    测试 NodeCommands.read() 中的部分失败修复
    验证：当部分命令读取成功后发生连接错误，已成功的结果不会被覆盖
    """
    print("测试 1: NodeCommands.read() 部分失败修复")
    
    from aredis.pipeline import NodeCommands, PipelineCommand
    
    class MockConnection:
        def __init__(self):
            self._read_count = 0
            
        def disconnect(self):
            pass
    
    # 创建计数器
    counter = ReadCounter(fail_after=2)
    
    # 创建 5 个命令
    commands = [
        PipelineCommand(('GET', 'key1')),
        PipelineCommand(('GET', 'key2')),
        PipelineCommand(('GET', 'key3')),
        PipelineCommand(('GET', 'key4')),
        PipelineCommand(('GET', 'key5')),
    ]
    
    # 重置所有 result
    for c in commands:
        c.result = None
    
    # 创建 NodeCommands
    node_commands = NodeCommands(counter.parse_response, MockConnection())
    node_commands.commands = commands
    
    # 执行 read
    await node_commands.read()
    
    # 验证：前 2 个命令应该成功，后 3 个应该是异常
    success_count = sum(1 for c in commands if c.result == b'OK')
    error_count = sum(1 for c in commands if isinstance(c.result, ConnectionError))
    
    print(f"  成功命令数: {success_count}, 异常命令数: {error_count}")
    
    # 前 2 个应该成功
    assert commands[0].result == b'OK', f"命令 0 应该成功，实际: {commands[0].result}"
    assert commands[1].result == b'OK', f"命令 1 应该成功，实际: {commands[1].result}"
    
    # 后 3 个应该是异常
    for i in range(2, 5):
        assert isinstance(commands[i].result, ConnectionError), \
            f"命令 {i} 应该是 ConnectionError，实际: {type(commands[i].result)}"
    
    print("  OK: 已成功读取的结果没有被覆盖")
    return True


async def test_default_no_retry_backward_compatibility():
    """
    测试默认情况下不重试（向后兼容）
    """
    print("\n测试 2: 默认不重试（向后兼容）")
    
    call_count = [0]
    
    class MockConnection:
        def __init__(self):
            self.retry_on_timeout = False
            self.awaiting_response = False
            self.pid = 0
            
        async def send_command(self, *args):
            call_count[0] += 1
            print(f"    第 {call_count[0]} 次尝试发送命令")
            raise ConnectionError("模拟连接失败")
            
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
    client = aredis.StrictRedis()
    client.connection_pool = MockConnectionPool()
    
    try:
        await client.execute_command('PING')
        print("  FAIL: 应该抛出 ConnectionError")
        return False
    except ConnectionError:
        print(f"  OK: 只尝试了 {call_count[0]} 次（期望 1 次）")
        assert call_count[0] == 1, f"期望 1 次尝试，实际 {call_count[0]} 次"
        return True


async def test_retry_with_max_retries():
    """
    测试设置 max_retries 后的重试行为
    """
    print("\n测试 3: 带 max_retries 的重试行为")
    
    call_count = [0]
    
    class MockConnection:
        def __init__(self):
            self.retry_on_timeout = True
            self.awaiting_response = False
            self.pid = 0
            
        async def send_command(self, *args):
            call_count[0] += 1
            print(f"    第 {call_count[0]} 次尝试发送命令")
            if call_count[0] <= 2:
                raise ConnectionError("模拟连接失败")
            # 第 3 次成功
            
        async def read_response(self):
            return b'OK'
        
        def disconnect(self):
            pass
    
    class MockConnectionPool:
        def get_connection(self):
            return MockConnection()
        
        def release(self, connection):
            pass
    
    # max_retries=2，应该尝试 3 次
    client = aredis.StrictRedis(
        max_retries=2,
        retry_delay=0.001  # 短延迟用于测试
    )
    client.connection_pool = MockConnectionPool()
    
    try:
        result = await client.execute_command('PING')
        print(f"  OK: 第 {call_count[0]} 次尝试成功")
        assert call_count[0] == 3, f"期望 3 次尝试，实际 {call_count[0]} 次"
        return True
    except ConnectionError as e:
        print(f"  FAIL: 不应该失败: {e}")
        return False


async def test_watch_no_retry():
    """
    测试 WATCH 状态下不重试
    """
    print("\n测试 4: WATCH 状态下不重试")
    
    call_count = [0]
    
    class MockConnection:
        def __init__(self):
            self.retry_on_timeout = True
            self.awaiting_response = False
            self.pid = 0
            
        async def send_command(self, *args):
            call_count[0] += 1
            print(f"    第 {call_count[0]} 次尝试")
            raise ConnectionError("模拟连接失败")
            
        async def read_response(self):
            return b'OK'
        
        def disconnect(self):
            pass
    
    class MockConnectionPool:
        def get_connection(self):
            return MockConnection()
        
        def release(self, connection):
            pass
    
    # 创建 pipeline
    client = aredis.StrictRedis(
        max_retries=2,
        retry_delay=0.001
    )
    
    # 获取 pipeline
    pipe = client.pipeline(transaction=False)
    pipe.connection_pool = MockConnectionPool()
    pipe.max_retries = 2
    pipe.retry_delay = 0.001
    pipe.watching = True  # 模拟 WATCH 状态
    pipe.connection = None
    pipe.command_stack = []
    pipe.scripts = set()
    pipe.explicit_transaction = False
    pipe.response_callbacks = {}
    
    try:
        await pipe.immediate_execute_command('GET', 'key')
        print("  FAIL: 应该抛出异常")
        return False
    except (ConnectionError, WatchError) as e:
        print(f"  OK: WATCH 状态下不重试，只尝试了 {call_count[0]} 次")
        assert call_count[0] == 1, f"期望 1 次尝试，实际 {call_count[0]} 次"
        return True


async def main():
    """运行所有测试"""
    print("=" * 60)
    print("测试 aredis 重连逻辑修复（最小必要测试）")
    print("=" * 60)
    
    all_passed = True
    
    # 测试 1: NodeCommands.read() 部分失败修复
    if not await test_node_commands_read_partial_failure():
        all_passed = False
    
    # 测试 2: 默认不重试（向后兼容）
    if not await test_default_no_retry_backward_compatibility():
        all_passed = False
    
    # 测试 3: 带 max_retries 的重试行为
    if not await test_retry_with_max_retries():
        all_passed = False
    
    # 测试 4: WATCH 状态下不重试
    if not await test_watch_no_retry():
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
