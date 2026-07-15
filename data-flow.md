# Spark-RPC 数据流详解

本文档描述 spark-rpc 框架从客户端发起调用请求到客户端接收回复的完整数据流。

---

## 一、整体架构概览

```mermaid
graph TB
    subgraph Client["客户端"]
        App["应用程序代码"]
        RC["RpcChannel<br/>(protobuf 适配层)"]
        RPC["RpcClient<br/>(核心调用逻辑)"]
        Codec_C["Codec<br/>(编解码器)"]
        Proto_C["Protocol<br/>(帧结构)"]
        Ser_C["Serializer<br/>(序列化)"]
        Comp_C["Compression<br/>(压缩)"]
        Crypto_C["CryptoProvider<br/>(加密)"]
    end

    subgraph Network["网络传输层"]
        TCP["muduo TcpConnection<br/>(TCP 连接)"]
    end

    subgraph Server["服务端"]
        RS["RpcServer<br/>(服务端核心)"]
        Pool["ThreadPool<br/>(工作线程池)"]
        Handler["RpcHandler<br/>(业务处理器)"]
        Codec_S["Codec<br/>(编解码器)"]
        Proto_S["Protocol<br/>(帧结构)"]
    end

    App --> RC
    RC --> RPC
    RPC --> Codec_C
    Codec_C --> Ser_C
    Codec_C --> Comp_C
    Codec_C --> Crypto_C
    Codec_C --> Proto_C
    RPC --> TCP
    TCP --> RS
    RS --> Codec_S
    Codec_S --> Proto_S
    RS --> Pool
    Pool --> Handler
```

### 关键组件说明

| 组件 | 文件 | 职责 |
|------|------|------|
| `RpcChannel` | `src/rpc_channel.cpp` | 适配 `google::protobuf::RpcChannel` 接口，使 protobuf 生成的 Stub 类能直接使用 |
| `RpcClient` | `src/rpc_client.cpp` | 核心客户端，负责发起调用、管理连接、处理响应 |
| `RpcServer` | `src/rpc_server.cpp` | 服务端核心，接受连接、解码请求、分发到处理器 |
| `Codec` | `src/codec.cpp` | 编解码管道：序列化 → 压缩 → 加密 → CRC32 → 帧组装 |
| `Protocol` | `include/spark_rpc/protocol.h` | 定义 28 字节帧头 `FrameHeader`、`RpcRequest`、`RpcResponse` |
| `Serializer` | `src/serialization.cpp` | Protobuf / JSON 序列化与反序列化 |
| `Compression` | `src/compression.cpp` | Zlib / Zstd 数据压缩 |
| `CryptoProvider` | `src/crypto.cpp` | AES-GCM 加密与解密 |

---

## 二、帧格式（Wire Protocol）

每个 RPC 消息在网络上传输时，都封装为一个 **28 字节帧头 + 变长消息体** 的二进制帧。

```mermaid
block-beta
    columns 28
    block:header:28
        columns 28
        magic["magic\n0x5250\n(2B)"]:2
        ver["version\n(1B)"]
        flags["flags\n(1B)"]
        mtype["msg_type\n(1B)"]
        serial["serialization\n(1B)"]
        comp["compression\n(1B)"]
        enc["encryption\n(1B)"]
        reqid["request_id\n(8B)"]:8
        bodylen["body_length\n(4B)"]:4
        cksum["CRC32\n(4B)"]:4
        rsv["reserved\n(4B)"]:4
    end
```

### 帧头字段详解

| 偏移 | 大小 | 字段 | 说明 |
|------|------|------|------|
| 0 | 2 | `magic` | 魔数 `0x5250`（字符 'RP'），网络字节序 |
| 2 | 1 | `version` | 协议版本，当前为 1 |
| 3 | 1 | `flags` | 保留标志位 |
| 4 | 1 | `message_type` | 消息类型：0=请求，1=响应，2=心跳 |
| 5 | 1 | `serialization` | 序列化方式：0=Protobuf，1=JSON |
| 6 | 1 | `compression` | 压缩方式：0=无，1=Zlib，2=Zstd |
| 7 | 1 | `encryption` | 加密方式：0=无，1=AES-GCM |
| 8 | 8 | `request_id` | 请求 ID（uint64，网络字节序） |
| 16 | 4 | `body_length` | 消息体长度（uint32，网络字节序） |
| 20 | 4 | `checksum` | 消息体 CRC32 校验和（uint32，网络字节序） |
| 24 | 4 | `reserved` | 保留字段 |

### 消息体结构

**请求消息体** (`BuildRequestBody`)：
```
[service_len: 2B][method_len: 2B][route_key_len: 2B][timeout_ms: 4B][service][method][route_key][payload]
```

**响应消息体** (`BuildResponseBody`)：
```
[status_code: 4B][error_message_len: 2B][error_message][payload]
```

---

## 三、完整数据流

### 3.1 客户端发起调用

```mermaid
sequenceDiagram
    participant App as 应用程序
    participant Entry as 入口层
    participant Client as RpcClient
    participant Codec as Codec
    participant Net as 网络层

    App->>Entry: 调用 RPC 方法
    Note over Entry: 四种入口方式<br/>RpcChannel / CallTyped<br/>CallMessage / Call

    Entry->>Client: 构造 RpcRequest
    Client->>Client: WaitConnected() 等待 TCP 连接
    Client->>Client: 分配 request_id = next_id_.fetch_add(1)

    Client->>Codec: EncodeRequest(request, options)
    Note over Codec: 编码管道<br/>序列化 → 压缩 → 加密 → CRC32

    Codec-->>Client: 返回 28B 帧头 + 加密消息体

    Client->>Client: 注册 PendingCall 到 pending_[request_id]
    Client->>Net: conn_->send(frame)
    Client->>Client: WaitFor(request_id, timeout_ms)<br/>阻塞在条件变量上
```

#### 调用入口详解

**方式 A：低层 `RpcClient::Call()`**（`src/rpc_client.cpp:92-128`）
- 直接传入原始 `RpcRequest` 和 `RpcResponse`
- 适用于需要完全控制的场景

**方式 B：`RpcClient::CallMessage()`**（`src/rpc_client.cpp:131-154`）
- 传入 protobuf Message 对象
- 内部自动调用 `SerializeMessage()` 序列化
- 返回时自动调用 `DeserializeMessage()` 反序列化

**方式 C：`RpcClient::CallTyped<ReqMsg, RespMsg>()`**（`include/spark_rpc/rpc_client.h:48-55`）
- 模板方法，类型安全
- 编译期检查 ReqMsg/RespMsg 是否为 protobuf Message

**方式 D：`RpcChannel::CallMethod()`**（`src/rpc_channel.cpp:12-42`）
- 适配 `google::protobuf::RpcChannel` 接口
- 支持 protobuf 生成的 `_Stub` 类直接调用

### 3.2 编码管道（发送方向）

```mermaid
graph LR
    A["RpcRequest"] --> B["BuildRequestBody<br/>打包字段"]
    B --> C{"需要压缩?<br/>size >= threshold"}
    C -->|是| D["Compress<br/>Zlib/Zstd"]
    C -->|否| E["跳过压缩"]
    D --> F{"需要加密?"}
    E --> F
    F -->|是| G["Encrypt<br/>AES-GCM"]
    F -->|否| H["跳过加密"]
    G --> I["CRC32 校验"]
    H --> I
    I --> J["EncodeHeader<br/>28B 帧头"]
    J --> K["帧 = 帧头 + 消息体"]
```

#### 编码步骤（`src/codec.cpp:323-356`）

1. **构建请求体** (`BuildRequestBody`, line 135)：将 service、method、route_key、timeout_ms、payload 打包为二进制字符串
2. **压缩** (`MaybeCompress`, line 59)：如果 `compression != kNone` 且 `payload.size() >= compression_threshold`（默认 1024 字节），调用 `Compress()` 进行压缩；否则降级为 `kNone`
3. **加密** (`EncryptIfNeeded`, line 76)：如果 `encryption != kNone`，使用 AES-GCM 加密压缩后的数据
4. **CRC32 校验**：对最终消息体计算 CRC32 校验和
5. **编码帧头** (`EncodeHeader`)：将所有字段按网络字节序写入 28 字节缓冲区
6. **组装帧**：`frame = header_buf + body`

### 3.3 网络传输

```mermaid
graph LR
    Client["客户端<br/>Caller Thread"] -->|"conn_->send(frame)"| EventLoop["muduo EventLoop<br/>IO 线程"]
    EventLoop -->|"内核 send()"| Kernel["TCP 内核缓冲区"]
    Kernel -->|"网络传输"| ServerKernel["服务端内核缓冲区"]
    ServerKernel -->|"epoll 通知"| ServerIO["服务端 IO 线程"]
```

- 客户端调用线程通过 `conn_->send(frame)` 将数据交给 muduo 的 EventLoop
- muduo 在 IO 线程中异步发送数据
- 数据通过 TCP 进入内核缓冲区，经网络传输到服务端

### 3.4 服务端接收与处理

```mermaid
sequenceDiagram
    participant Net as 网络层
    participant Server as RpcServer
    participant Codec as Codec
    participant Pool as ThreadPool
    participant Handler as RpcHandler

    Net->>Server: OnMessage() 接收数据
    Note over Server: 帧提取循环<br/>处理 TCP 粘包

    Server->>Codec: DecodeFrame(frame)
    Note over Codec: 解码管道<br/>校验 → 解密 → 解压 → 解析

    Codec-->>Server: 返回 DecodedFrame

    alt 消息类型 = 请求
        Server->>Pool: Submit(lambda)
        Note over Pool: IO 线程返回<br/>业务逻辑在工作线程执行

        Pool->>Handler: 查找 handlers_[service#method]
        Handler->>Handler: 执行业务逻辑
        Handler-->>Pool: 返回 RpcResponse

        Pool->>Codec: EncodeResponse(response)
        Codec-->>Pool: 返回 response frame
        Pool->>Net: conn->getLoop()->runInLoop(send)
        Note over Pool: 将发送操作<br/>调度回 IO 线程
    else 消息类型 = 心跳
        Server->>Net: 立即编码并发送心跳响应
    end
```

#### 服务端处理步骤（`src/rpc_server.cpp`）

**1. 接收数据** (`OnMessage`, line 76-113)
- **帧提取循环**：处理 TCP 粘包问题
  - 检查可读字节数是否 >= 28（帧头最小长度）
  - 读取帧头获取 `body_length`
  - 检查完整帧是否到达：`readableBytes() >= total_len`
  - 如果帧不完整（半包），等待更多数据
  - 提取完整帧并从缓冲区消费

**2. 解码帧** (`DecodeFrame`, `src/codec.cpp:258-318`)
- 校验帧头最小长度
- 解码 28 字节帧头
- 验证魔数 `0x5250`
- 验证帧完整性
- 验证 CRC32 校验和
- 解密（如果需要）
- 解压（如果需要）
- 解析消息体字段

**3. 分发请求** (`HandleDecodedFrame`, line 116-128)
- `kRequest`：调用 `HandleRequest()`
- `kHeartbeat`：立即编码并发送心跳响应

**4. 执行业务逻辑** (`HandleRequest`, line 131-158)
- 提交到工作线程池：`worker_pool_.Submit(lambda)`
- 构建响应：复制 request_id、serialization、compression、encryption
- 查找处理器：`handlers_[MakeHandlerKey(req.service, req.method)]`
- 执行处理器：`it->second(req, response, &error)`
- 编码响应：`EncodeResponse(response, options_, frame, &error)`
- 调度发送：`conn->getLoop()->runInLoop([conn, frame]() { conn->send(frame); })`

### 3.5 编码管道（接收方向）

```mermaid
graph LR
    A["接收帧"] --> B["DecodeHeader<br/>解析 28B 帧头"]
    B --> C{"校验魔数<br/>== 0x5250?"}
    C -->|否| D["错误: magic mismatch"]
    C -->|是| E{"CRC32 校验?"}
    E -->|失败| F["错误: checksum mismatch"]
    E -->|通过| G{"需要解密?"}
    G -->|是| H["Decrypt<br/>AES-GCM"]
    G -->|否| I["跳过解密"]
    H --> J{"需要解压?"}
    I --> J
    J -->|是| K["Decompress<br/>Zlib/Zstd"]
    J -->|否| L["跳过解压"]
    K --> M["ParseBody<br/>解析消息体字段"]
    L --> M
```

### 3.6 响应返回客户端

```mermaid
sequenceDiagram
    participant Net as 网络层
    participant Client as RpcClient
    participant Codec as Codec
    participant Pending as PendingCall
    participant App as 应用程序

    Net->>Client: OnMessage() 接收响应帧
    Note over Client: 帧提取循环

    Client->>Codec: DecodeFrame(frame)
    Codec-->>Client: 返回 RpcResponse

    Client->>Client: HandleFrame() → 只处理 kResponse

    Client->>Pending: Fulfill(request_id, response)
    Note over Pending: 查找 pending_[request_id]<br/>设置 result.ok = (status_code == 0)<br/>设置 ready = true

    Pending->>Client: cv_.notify_all()
    Note over Client: 唤醒阻塞的调用线程

    Client->>App: WaitFor() 返回
    Note over Client: 移动结果到调用方<br/>从 pending_ 中删除条目

    App->>App: DeserializeMessage()<br/>反序列化 protobuf Message
```

---

## 四、线程模型

```mermaid
graph TB
    subgraph ClientSide["客户端线程"]
        Caller["Caller Thread<br/>应用程序线程<br/>阻塞在 cv_.wait_for()"]
        EL_C["EventLoopThread<br/>muduo 事件循环<br/>TCP 连接/发送/接收/心跳"]
    end

    subgraph ServerSide["服务端线程"]
        IO["IO Threads<br/>muduo 多 Reactor<br/>接受连接/读写 TCP/帧提取"]
        Worker["Worker Threads<br/>ThreadPool<br/>执行业务 Handler"]
        KeepAlive["KeepAlive Thread<br/>Etcd 租约刷新"]
        Watcher["Watcher Thread<br/>Etcd Watch 监听"]
    end

    Caller -->|"send()"| EL_C
    EL_C -->|"网络"| IO
    IO -->|"Submit()"| Worker
    Worker -->|"runInLoop()"| IO
```

| 线程 | 位置 | 职责 |
|------|------|------|
| **Caller Thread** | 客户端应用线程 | 阻塞在 `Call()`/`WaitFor()` 的条件变量上，等待响应或超时 |
| **EventLoopThread** | `rpc_client.h:75` `loop_thread_` | 运行 muduo 事件循环：TCP 连接、发送、接收、心跳定时器 |
| **IO Threads** | `rpc_server.cpp:12` `server_.setThreadNum(io_threads)` | muduo 多 Reactor：接受连接、读写 TCP 数据、帧提取 |
| **Worker Threads** | `rpc_server.h:74` `worker_pool_` | 执行业务 Handler（通过 `RegisterHandler`/`RegisterHandlerTyped` 注册） |
| **KeepAlive Thread** | `etcd_registry.h:51` | 定期刷新 Etcd 租约 TTL |
| **Watcher Thread** | `etcd_registry.h:62` | 长轮询 Etcd `/v3/watch` 保持本地缓存最新 |

---

## 五、错误处理

| 错误场景 | 位置 | 处理方式 |
|----------|------|----------|
| 连接超时 | `rpc_client.cpp:272-279` | `WaitConnected()` 超时返回 false，错误信息 "connection not ready" |
| 帧解码失败 | `rpc_server.cpp:95-110` | 发送结构化错误响应（包含真实 request_id），然后关闭连接 |
| 处理器未找到 | `rpc_server.cpp:141-143` | `status_code = -1`，`error_message = "handler not found"` |
| 处理器执行失败 | `rpc_server.cpp:146-150` | `status_code = -2`，错误信息由处理器设置 |
| 客户端超时 | `rpc_client.cpp:231-244` | `cv_.wait_for()` 超时，删除 pending 条目，返回 "rpc call timeout" |
| CRC32 校验失败 | `src/codec.cpp:285-291` | 返回错误 "checksum mismatch" |
| 魔数不匹配 | `src/codec.cpp:272-277` | 返回错误 "magic mismatch" |
| AES-GCM 解密失败 | `src/crypto.cpp:139-145` | 返回错误 "aes-gcm decrypt failed" |
| 线程池异常 | `src/thread_pool.cpp:86-93` | try-catch 捕获异常，记录到 stderr，工作线程继续运行 |

---

## 六、心跳机制

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant Server as 服务端

    loop 每 15 秒
        Client->>Server: Heartbeat Frame<br/>(header_only, body_length=0,<br/>message_type=kHeartbeat)
        Server->>Client: Heartbeat Response<br/>(same request_id)
    end
```

- **客户端**：通过 `loop_->runEvery(15_seconds)` 定时发送心跳帧（仅帧头，`body_length=0`）
- **服务端**：收到心跳后立即编码并发送回相同 `request_id` 的心跳响应

---

## 七、关键数据结构

```mermaid
classDiagram
    class FrameHeader {
        +uint16_t magic
        +uint8_t version
        +uint8_t flags
        +MessageType message_type
        +SerializationType serialization
        +CompressionType compression
        +EncryptionType encryption
        +uint64_t request_id
        +uint32_t body_length
        +uint32_t checksum
        +uint32_t reserved
    }

    class RpcRequest {
        +uint64_t request_id
        +string service
        +string method
        +string route_key
        +string payload
        +uint32_t timeout_ms
        +SerializationType serialization
        +CompressionType compression
        +EncryptionType encryption
    }

    class RpcResponse {
        +uint64_t request_id
        +int32_t status_code
        +string error_message
        +string payload
        +SerializationType serialization
        +CompressionType compression
        +EncryptionType encryption
    }

    class RpcCallResult {
        +bool ok
        +RpcResponse response
        +string error
    }

    class PendingCall {
        +RpcCallResult result
        +bool ready
    }

    class DecodedFrame {
        +MessageType type
        +RpcRequest request
        +RpcResponse response
    }

    FrameHeader --> RpcRequest : "frame = header + body"
    FrameHeader --> RpcResponse : "frame = header + body"
    RpcRequest --> DecodedFrame : "type=kRequest"
    RpcResponse --> DecodedFrame : "type=kResponse"
    RpcResponse --> RpcCallResult : "返回给调用方"
    RpcCallResult --> PendingCall : "存入 pending_ map"
```

---

## 八、集群调用（RpcClientCluster）

当使用 `RpcClientCluster` 时，调用流程额外包含服务发现和负载均衡：

```mermaid
sequenceDiagram
    participant App as 应用程序
    participant Cluster as RpcClientCluster
    participant Registry as EtcdRegistry
    participant LB as LoadBalancer
    participant Client as RpcClient

    App->>Cluster: Call(service, method, request)
    Cluster->>Registry: List(service)
    Registry-->>Cluster: 返回可用 Endpoint 列表
    Cluster->>LB: Select(service, endpoints)
    LB-->>Cluster: 选择一个 Endpoint
    Cluster->>Cluster: GetOrCreateClient(chosen)<br/>懒创建 RpcClient 并缓存
    Cluster->>Client: client->Call(request, response)
    Note over Client: 标准 RPC 调用流程
    Client-->>Cluster: 返回结果
    Cluster-->>App: 返回结果
```

| 组件 | 文件 | 职责 |
|------|------|------|
| `RpcClientCluster` | `include/spark_rpc/rpc_client.h` | 多节点客户端，集成负载均衡和服务发现 |
| `EtcdRegistry` | `src/etcd_registry.cpp` | Etcd v3 服务注册与发现，Watch 监听变化 |
| `LoadBalancer` | `src/load_balancer.cpp` | 负载均衡策略：Round Robin / Random |

---

## 九、总结

完整的 RPC 调用数据流：

```
应用程序 → 序列化(Protobuf/JSON) → 构建请求体 → 压缩(Zlib/Zstd) → 加密(AES-GCM) → CRC32校验 → 帧组装(28B帧头+消息体) → TCP发送
    ↓
网络传输
    ↓
TCP接收 → 帧提取(处理粘包) → 校验魔数/CRC32 → 解密 → 解压 → 解析请求体 → 查找处理器 → 执行业务逻辑 → 构建响应 → 编码响应帧 → TCP发送
    ↓
网络传输
    ↓
TCP接收 → 帧提取 → 解码响应帧 → 查找 PendingCall → 填充结果 → 唤醒条件变量 → WaitFor返回 → 反序列化 → 应用程序收到结果
```
