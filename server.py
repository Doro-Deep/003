import asyncio
import websockets
import json
from datetime import datetime

# ==================== 配置参数 ====================
# 消息最大长度（字节），防止超大消息攻击
MAX_MESSAGE_SIZE = 1024 * 10  # 10KB
# 昵称最大长度
MAX_NICKNAME_LENGTH = 20
# 昵称最小长度
MIN_NICKNAME_LENGTH = 2
# 聊天消息最大长度
MAX_CONTENT_LENGTH = 500
# 消息发送间隔限制（秒），防止刷屏
MESSAGE_RATE_LIMIT = 0.1

# ==================== 全局变量 ====================
# 存储所有连接的客户端，格式：{websocket: 昵称}
connected_clients = {}

# ==================== 工具函数 ====================
def get_current_time():
    """
    获取当前时间的字符串格式
    :return: 格式化的时间字符串，如 '2026-04-27 14:30:00'
    """
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S')

def is_valid_nickname(nickname):
    """
    验证昵称是否合法
    :param nickname: 用户昵称
    :return: (是否合法, 错误信息
    """
    # 检查昵称是否为空
    if not nickname or not nickname.strip():
        return False, "昵称不能为空"
    
    # 去除首尾空格
    nickname = nickname.strip()
    
    # 检查长度
    if len(nickname) < MIN_NICKNAME_LENGTH:
        return False, f"昵称至少需要{MIN_NICKNAME_LENGTH}个字符"
    
    if len(nickname) > MAX_NICKNAME_LENGTH:
        return False, f"昵称不能超过{MAX_NICKNAME_LENGTH}个字符"
    
    # 检查是否包含特殊字符（可选，根据需求调整）
    # 这里允许字母、数字、中文和常见符号
    import re
    # 允许的字符：中文、英文、数字、下划线、空格
    if not re.match(r'^[\u4e00-\u9fa5a-zA-Z0-9_\s]+$', nickname):
        return False, "昵称包含非法字符"
    
    return True, ""

def is_valid_content(content):
    """
    验证消息内容是否合法
    :param content: 消息内容
    :return: (是否合法, 错误信息, 处理后的内容
    """
    # 检查内容是否为空
    if content is None:
        return False, "消息内容为空", ""
    
    # 转换为字符串并去除首尾空格
    content = str(content).strip()
    
    # 检查长度
    if len(content) == 0:
        return False, "消息不能为空", ""
    
    if len(content) > MAX_CONTENT_LENGTH:
        return False, f"消息不能超过{MAX_CONTENT_LENGTH}个字符", ""
    
    # 过滤危险内容（防止XSS等攻击，虽然在纯文本聊天室风险较低）
    # 替换 HTML 特殊字符
    content = content.replace('<', '&lt;').replace('>', '&gt;')
    content = content.replace('&', '&amp;').replace('"', '&quot;')
    
    return True, "", content

def safe_json_loads(json_string):
    """
    安全解析 JSON 字符串，防止恶意构造的 JSON 导致解析错误
    :param json_string: JSON 字符串
    :return: (解析成功, 解析结果/错误信息)
    """
    try:
        # 检查 JSON 字符串长度
        if len(json_string) > MAX_MESSAGE_SIZE:
            return False, f"消息太长，最大允许{MAX_MESSAGE_SIZE}字节"
        
        # 解析 JSON
        data = json.loads(json_string)
        
        # 确保解析结果是字典
        if not isinstance(data, dict):
            return False, "消息格式错误，应为 JSON 对象"
        
        return True, data
        
    except json.JSONDecodeError as e:
        return False, f"JSON 解析错误: {str(e)}"
    except Exception as e:
        return False, f"解析消息时发生未知错误: {str(e)}"

# ==================== 核心功能函数 ====================
async def send_to_client(websocket, message):
    """
    安全地向单个客户端发送消息，捕获所有异常
    :param websocket: 客户端 WebSocket 连接
    :param message: 要发送的消息字典
    """
    try:
        # 将消息转换为 JSON 字符串
        json_message = json.dumps(message, ensure_ascii=False)
        
        # 发送消息
        await websocket.send(json_message)
        
        return True
        
    except websockets.exceptions.ConnectionClosed:
        # 连接已关闭
        return False
    except Exception as e:
        # 其他异常
        print(f"[{get_current_time()}] 向客户端发送消息失败: {str(e)}")
        return False

async def broadcast_message(message, exclude_websocket=None):
    """
    安全地向所有连接的客户端广播消息
    即使某些客户端发送失败，也不会影响其他客户端
    :param message: 要发送的消息字典
    :param exclude_websocket: 要排除的客户端（可选）
    """
    # 没有在线用户，直接返回
    if not connected_clients:
        return
    
    # 记录发送失败的客户端列表
    failed_clients = []
    
    # 遍历所有客户端，逐个发送
    for websocket in list(connected_clients.keys()):
        # 跳过要排除的客户端
        if exclude_websocket and websocket == exclude_websocket:
            continue
        
        # 尝试发送消息
        success = await send_to_client(websocket, message)
        
        # 如果发送失败，记录下来
        if not success:
            failed_clients.append(websocket)
    
    # 处理发送失败的客户端（可能已经断开连接）
    for websocket in failed_clients:
        if websocket in connected_clients:
            nickname = connected_clients[websocket]
            print(f"[{get_current_time()}] 检测到客户端 '{nickname}' 连接异常，准备移除")
            
            # 从连接列表中移除
            del connected_clients[websocket]
            
            # 广播用户离开消息
            leave_message = {
                'type': 'system',
                'content': f'{nickname} 离开了聊天室',
                'timestamp': get_current_time()
            }
            await broadcast_message(leave_message)
            
            # 广播更新后的用户列表
            user_list_message = {
                'type': 'user_list',
                'users': list(connected_clients.values())
            }
            await broadcast_message(user_list_message)

async def handle_client(websocket):
    """
    处理每个客户端连接的异步函数
    :param websocket: 客户端的 WebSocket 连接对象
    """
    nickname = None
    
    try:
        # ==================== 第一步：接收并验证昵称 ====================
        print(f"[{get_current_time()}] 新客户端连接，等待昵称...")
        
        # 接收初始消息（包含昵称）
        try:
            # 设置接收超时，防止客户端只连接不发送数据
            initial_message = await asyncio.wait_for(
                websocket.recv(),
                timeout=10.0  # 10秒超时
            )
        except asyncio.TimeoutError:
            print(f"[{get_current_time()}] 客户端超时未发送昵称，断开连接")
            return
        
        # 安全解析 JSON
        parse_success, parse_result = safe_json_loads(initial_message)
        if not parse_success:
            print(f"[{get_current_time()}] 客户端发送的昵称消息格式错误: {parse_result}")
            # 发送错误消息给客户端
            error_message = {
                'type': 'error',
                'content': f'登录失败: {parse_result}'
            }
            await send_to_client(websocket, error_message)
            return
        
        # 获取昵称
        data = parse_result
        nickname = data.get('nickname', '')
        
        # 验证昵称
        valid_nickname, error_msg = is_valid_nickname(nickname)
        if not valid_nickname:
            print(f"[{get_current_time()}] 客户端昵称验证失败: {error_msg}")
            # 发送错误消息给客户端
            error_message = {
                'type': 'error',
                'content': f'昵称无效: {error_msg}'
            }
            await send_to_client(websocket, error_message)
            return
        
        # 去除昵称首尾空格
        nickname = nickname.strip()
        
        # 检查昵称是否已存在（可选，防止重名）
        if nickname in connected_clients.values():
            print(f"[{get_current_time()}] 昵称 '{nickname}' 已被使用")
            error_message = {
                'type': 'error',
                'content': '该昵称已被使用，请换一个'
            }
            await send_to_client(websocket, error_message)
            return
        
        # ==================== 第二步：添加到在线用户列表 ====================
        connected_clients[websocket] = nickname
        print(f"[{get_current_time()}] 用户 '{nickname}' 加入了聊天室（当前在线: {len(connected_clients)} 人)")
        
        # 向所有客户端广播用户加入消息
        join_message = {
            'type': 'system',
            'content': f'{nickname} 加入了聊天室',
            'timestamp': get_current_time()
        }
        await broadcast_message(join_message)
        
        # 向新用户发送在线用户列表
        user_list_message = {
            'type': 'user_list',
            'users': list(connected_clients.values())
        }
        await send_to_client(websocket, user_list_message)
        
        # ==================== 第三步：持续监听客户端消息 ====================
        print(f"[{get_current_time()}] 开始监听用户 '{nickname}' 的消息")
        
        async for message in websocket:
            try:
                # 1. 检查消息长度
                if len(message) > MAX_MESSAGE_SIZE:
                    print(f"[{get_current_time()}] 用户 '{nickname}' 发送的消息超过长度限制")
                    error_message = {
                        'type': 'error',
                        'content': f'消息太长，最大允许{MAX_MESSAGE_SIZE}字节'
                    }
                    await send_to_client(websocket, error_message)
                    continue
                
                # 2. 安全解析 JSON
                parse_success, parse_result = safe_json_loads(message)
                if not parse_success:
                    print(f"[{get_current_time()}] 用户 '{nickname}' 发送的消息格式错误: {parse_result}")
                    error_message = {
                        'type': 'error',
                        'content': f'消息格式错误: {parse_result}'
                    }
                    await send_to_client(websocket, error_message)
                    continue
                
                # 3. 验证消息类型
                message_data = parse_result
                
                # 检查是否包含必要的字段
                if 'content' not in message_data:
                    print(f"[{get_current_time()}] 用户 '{nickname}' 发送的消息缺少 content 字段")
                    error_message = {
                        'type': 'error',
                        'content': '消息格式错误，缺少 content 字段'
                    }
                    await send_to_client(websocket, error_message)
                    continue
                
                # 4. 验证消息内容
                content = message_data.get('content', '')
                valid_content, error_msg, filtered_content = is_valid_content(content)
                
                if not valid_content:
                    print(f"[{get_current_time()}] 用户 '{nickname}' 发送的消息验证失败: {error_msg}")
                    error_message = {
                        'type': 'error',
                        'content': f'消息无效: {error_msg}'
                    }
                    await send_to_client(websocket, error_message)
                    continue
                
                # 5. 构建并广播聊天消息
                chat_message = {
                    'type': 'chat',
                    'nickname': nickname,
                    'content': filtered_content,
                    'timestamp': get_current_time()
                }
                
                # 广播给所有在线用户
                await broadcast_message(chat_message)
                
                # 打印日志
                print(f"[{get_current_time()}] {nickname}: {filtered_content[:50]}{'...' if len(filtered_content) > 50 else ''}")
                
                # 6. 简单的频率限制（防止刷屏）
                await asyncio.sleep(MESSAGE_RATE_LIMIT)
                
            except websockets.exceptions.ConnectionClosed:
                # 客户端正常关闭连接
                print(f"[{get_current_time()}] 用户 '{nickname}' 主动断开连接")
                break
            except Exception as e:
                # 其他异常，记录但不中断连接
                print(f"[{get_current_time()}] 处理用户 '{nickname}' 消息时发生错误: {str(e)}")
                # 发送错误消息给客户端，但不关闭连接
                try:
                    error_message = {
                        'type': 'error',
                        'content': '处理消息时发生错误，请重试'
                    }
                    await send_to_client(websocket, error_message)
                except:
                    pass
                
    except websockets.exceptions.ConnectionClosed as e:
        # 客户端连接意外关闭
        if nickname:
            print(f"[{get_current_time()}] 用户 '{nickname}' 连接意外断开: code={e.code}, reason={e.reason}")
        else:
            print(f"[{get_current_time()}] 未登录客户端连接断开")
    except asyncio.TimeoutError:
        print(f"[{get_current_time()}] 客户端操作超时")
    except Exception as e:
        # 捕获所有其他异常
        print(f"[{get_current_time()}] 处理客户端连接时发生未知错误: {str(e)}")
        import traceback
        traceback.print_exc()
    finally:
        # ==================== 清理工作 ====================
        # 检查用户是否在连接列表中
        if websocket in connected_clients:
            # 获取用户昵称（如果还没有的话）
            if nickname is None:
                nickname = connected_clients[websocket]
            
            # 从连接列表中移除
            del connected_clients[websocket]
            
            print(f"[{get_current_time()}] 用户 '{nickname}' 离开了聊天室（当前在线: {len(connected_clients)} 人)")
            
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

# ==================== 主函数 ====================
async def main():
    """
    主函数：启动 WebSocket 服务器
    """
    # 定义服务器地址和端口
    host = 'localhost'
    port = 8765
    
    print(f"{'='*60}")
    print(f"简易在线聊天室服务器（增强版）已启动")
    print(f"服务器地址: ws://{host}:{port}")
    print(f"按 Ctrl+C 停止服务器")
    print(f"{'='*60}")
    print()
    print(f"【安全特性：")
    print(f"  - 消息最大长度: {MAX_MESSAGE_SIZE} 字节")
    print(f"  - 昵称长度限制: {MIN_NICKNAME_LENGTH}-{MAX_NICKNAME_LENGTH} 字符")
    print(f"  - 消息内容长度限制: 最大 {MAX_CONTENT_LENGTH} 字符")
    print(f"  - 消息发送频率限制: {MESSAGE_RATE_LIMIT} 秒/条")
    print(f"  - 异常消息过滤和安全解析")
    print(f"  - 广播消息异常隔离（单个客户端失败不影响其他客户端")
    print(f"{'='*60}")
    print()
    
    # 创建并启动 WebSocket 服务器
    async with websockets.serve(
        handle_client,
        host,
        port,
        max_size=MAX_MESSAGE_SIZE  # 设置 WebSocket 库层面的消息大小限制
    ):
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
        print(f"{'='*60}")
        print("服务器已停止")
        print(f"{'='*60}")
