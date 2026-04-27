import asyncio
import websockets
import json
from datetime import datetime

# 存储所有连接的客户端，格式：{websocket: 昵称}
connected_clients = {}

async def handle_client(websocket):
    """
    处理每个客户端连接的异步函数
    :param websocket: 客户端的 WebSocket 连接对象
    """
    try:
        # 第一步：接收客户端发送的昵称
        # 客户端会先发送一个 JSON 消息，包含昵称信息
        initial_message = await websocket.recv()
        # 解析 JSON 数据
        data = json.loads(initial_message)
        # 获取用户昵称
        nickname = data.get('nickname', '匿名用户')
        
        # 将新用户添加到在线用户列表
        connected_clients[websocket] = nickname
        print(f"[{get_current_time()}] 用户 '{nickname}' 加入了聊天室")
        
        # 第二步：向所有客户端广播用户加入消息
        # 构建系统消息
        join_message = {
            'type': 'system',
            'content': f'{nickname} 加入了聊天室',
            'timestamp': get_current_time()
        }
        # 广播给所有在线用户
        await broadcast_message(join_message)
        
        # 第三步：向新用户发送在线用户列表
        # 构建在线用户列表消息
        user_list_message = {
            'type': 'user_list',
            'users': list(connected_clients.values())
        }
        # 只发送给当前用户
        await websocket.send(json.dumps(user_list_message))
        
        # 第四步：持续监听客户端消息
        # 当客户端发送消息时，处理并广播
        async for message in websocket:
            # 解析客户端消息
            message_data = json.loads(message)
            
            # 构建聊天消息
            chat_message = {
                'type': 'chat',
                'nickname': nickname,
                'content': message_data.get('content', ''),
                'timestamp': get_current_time()
            }
            
            # 广播给所有在线用户
            await broadcast_message(chat_message)
            
    except websockets.exceptions.ConnectionClosed:
        # 客户端连接关闭时的处理
        print(f"[{get_current_time()}] 客户端连接意外断开")
    except Exception as e:
        # 其他异常处理
        print(f"[{get_current_time()}] 发生错误: {str(e)}")
    finally:
        # 无论是否发生异常，都执行清理工作
        # 检查用户是否在连接列表中
        if websocket in connected_clients:
            # 获取用户昵称
            nickname = connected_clients[websocket]
            # 从连接列表中移除
            del connected_clients[websocket]
            
            print(f"[{get_current_time()}] 用户 '{nickname}' 离开了聊天室")
            
            # 构建用户离开消息
            leave_message = {
                'type': 'system',
                'content': f'{nickname} 离开了聊天室',
                'timestamp': get_current_time()
            }
            # 广播给所有在线用户
            await broadcast_message(leave_message)
            
            # 广播更新后的用户列表
            user_list_message = {
                'type': 'user_list',
                'users': list(connected_clients.values())
            }
            await broadcast_message(user_list_message)

async def broadcast_message(message):
    """
    向所有连接的客户端广播消息
    :param message: 要发送的消息字典
    """
    # 只有当有在线用户时才广播
    if connected_clients:
        # 将消息转换为 JSON 字符串
        json_message = json.dumps(message)
        # 同时向所有客户端发送消息
        # asyncio.gather 用于并行执行多个异步任务
        await asyncio.gather(
            *[client.send(json_message) for client in connected_clients]
        )

def get_current_time():
    """
    获取当前时间的字符串格式
    :return: 格式化的时间字符串，如 '2026-04-27 14:30:00'
    """
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')

async def main():
    """
    主函数：启动 WebSocket 服务器
    """
    # 定义服务器地址和端口
    host = 'localhost'
    port = 8765
    
    print(f"{'='*50}")
    print(f"简易在线聊天室服务器已启动")
    print(f"服务器地址: ws://{host}:{port}")
    print(f"按 Ctrl+C 停止服务器")
    print(f"{'='*50}")
    print()
    
    # 创建并启动 WebSocket 服务器
    # handle_client 函数会在每个新连接时被调用
    async with websockets.serve(handle_client, host, port):
        # 运行服务器直到被中断
        await asyncio.Future()

if __name__ == '__main__':
    # 程序入口
    try:
        # 运行主异步函数
        asyncio.run(main())
    except KeyboardInterrupt:
        # 捕获 Ctrl+C 中断
        print()
        print(f"{'='*50}")
        print("服务器已停止")
        print(f"{'='*50}")
