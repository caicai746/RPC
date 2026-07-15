# Spark-RPC 学习路径

## 项目概览

这是一个 **~2500 行核心代码** 的轻量级 C++17 RPC 框架，建立在 muduo 网络库之上，非常适合用来学习 RPC 框架的完整实现。下面给出从零到精通的学习路径。

------

## 第一阶段：概念准备（1-2 天）

在阅读源码之前，确保理解以下概念：

| 概念                 | 说明                                                         | 推荐资源                              |
| -------------------- | ------------------------------------------------------------ | ------------------------------------- |
| **RPC 基本原理**     | 远程过程调用：客户端像调用本地函数一样调用远程服务           | 搜索 "RPC principle"                  |
| **Protocol Buffers** | Google 的二进制序列化格式，看懂 `.proto` 文件和生成代码      | [protobuf.dev](https://protobuf.dev/) |
| **muduo 网络库**     | 陈硕的 C++ 非阻塞网络库（one loop per thread + thread pool） | 《Linux 多线程服务端编程》            |
| **Etcd**             | 分布式 KV 存储，用于服务注册与发现                           | [etcd.io](https://etcd.io/)           |
| **TCP 粘包/拆包**    | 自定义协议必须处理的边界问题                                 | 搜索 "TCP sticky packet"              |
| **AES-GCM**          | 认证加密算法，同时保证机密性和完整性                         | 了解概念即可                          |

------

## 第二阶段：跟随数据流阅读（3-5 天）

这是最核心的学习阶段。**按数据流经的顺序** 阅读，而不是按文件目录顺序。

### 第 1 天：网络协议层（协议设计是 RPC 的灵魂）

**→ 阅读顺序：**

1. **[include/spark_rpc/protocol.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/protocol.h)** — 先看 `FrameHeader` 结构体（28 字节的二进制帧头），理解每个字段的含义：
   - `magic` = `0x5250` 魔数校验
   - `message_type` 区分请求/响应/心跳
   - `serialization` / `compression` / `encryption` 控制编解码管道
   - `checksum` CRC32 完整性校验
   - 自己画出帧格式图
2. **[include/spark_rpc/protocol.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/protocol.h)** — 再看 `RpcRequest` 和 `RpcResponse` 结构体，理解 body 的组织方式：
   - 请求 body：`[service][method][route_key][timeout][payload]`
   - 响应 body：`[status_code][error][payload]`
3. **[src/protocol.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/protocol.cpp)** — 看 `EncodeHeader/DecodeHeader` 的实现：
   - `memcpy` + `htonl/htons` 网络字节序转换
   - 理解为什么用大端序（网络字节序）

**→ 学习目标：** 能画出完整的帧格式图，解释每一字节的含义。

------

### 第 2 天：编码管道（压缩→加密→校验）

**→ 阅读顺序：**

1. **[include/spark_rpc/compression.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/compression.h)** + **[src/compression.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/compression.cpp)** — 压缩层：
   - `Compress()` 的 **threshold 降级机制**（小于阈值跳过压缩）是一个绝妙的工程实践
   - `ZlibCompress/ZstdCompress` 两种算法
   - 注意：`CompressionType::kNone` 不是"不做"，而是"尝试后降级了"
2. **[include/spark_rpc/crypto.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/crypto.h)** + **[src/crypto.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/crypto.cpp)** — 加密层：
   - OpenSSL EVP API 的使用范式
   - AES-GCM 的 12 字节 IV（nonce）、16 字节 tag（认证标签）
   - `EVP_EncryptInit_ex` → `EVP_EncryptUpdate` → `EVP_EncryptFinal_ex` 三段式
3. **[include/spark_rpc/codec.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/codec.h)** + **[src/codec.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/codec.cpp)** — **这是整个框架最重要的文件**，核心编解码管道：
   - `EncodeRequest`：构建 body → 压缩 → 加密 → CRC32 → 组合帧头 → 输出缓冲区
   - `DecodeFrame`：校验 CRC32 → 解密 → 解压 → 解析字段
   - 理解 `CodecOptions` 中每个参数的作用

**→ 学习目标：** 理解"管道模式"（pipeline pattern）在 RPC 框架中的应用。

------

### 第 3 天：序列化 + 服务端核心

1. **[include/spark_rpc/serialization.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/serialization.h)** + **[src/serialization.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/serialization.cpp)** — 序列化层：
   - `ProtobufSerializer` 使用 `SerializeToString/ParseFromString`
   - `JsonSerializer` 使用 `MessageToJsonString/JsonStringToMessage`
   - 工厂函数 `GetSerializer()` 的多态设计
2. **[include/spark_rpc/rpc_server.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/rpc_server.h)** + **[src/rpc_server.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/rpc_server.cpp)** — 服务端：
   - `RegisterHandlerTyped<Req, Resp>()` 的模板设计 — 如何用 lambda 实现类型安全的 handler 注册
   - muduo `TcpServer` 的回调注册（`onConnection` / `onMessage`）
   - **粘包处理**：用 `Buffer` + `readableBytes()` 检测完整帧
   - 请求分发到 `ThreadPool` 的工作流程
   - 可选：Etcd 注册的接入点

**→ 学习目标：** 理解模板如何实现类型擦除，以及 muduo 的 one-loop-per-thread 模型。

------

### 第 4 天：客户端 + 服务发现 + 负载均衡

1. **[include/spark_rpc/rpc_client.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/rpc_client.h)** + **[src/rpc_client.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/rpc_client.cpp)** — 客户端：
   - 单连接 `RpcClient`：心跳机制（15 秒间隔）、**同步阻塞调用** 用 `condition_variable` + `mutex` 实现
   - `CallTyped<Req, Resp>()` 的模板自动装箱/拆箱
   - 集群客户端 `RpcClientCluster`：懒创建连接、组合 Registry + LoadBalancer
   - 关键细节：`request_id` 如何匹配请求与响应
2. **[include/spark_rpc/registry.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/registry.h)** + **[src/registry.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/registry.cpp)** — 注册中心抽象：
   - `Registry` 接口：`Register/Unregister/List` 三个纯虚函数
   - `LocalRegistry`：`map<string, vector<Endpoint>>` + `mutex`
3. **[include/spark_rpc/etcd_registry.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/etcd_registry.h)** + **[src/etcd_registry.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/etcd_registry.cpp)** — Etcd 注册中心：
   - 使用 cpp-httplib 发 HTTP 请求到 Etcd v3 REST API（不用 gRPC，轻量！）
   - 服务端：grant lease → put key → 后台 keepalive 续约
   - 客户端：range 查询 → 长轮询 watch 实现动态感知
   - Base64 编解码（Etcd API 约定）
4. **[include/spark_rpc/load_balancer.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/load_balancer.h)** + **[src/load_balancer.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/load_balancer.cpp)** — 负载均衡：
   - Round Robin：`atomic<uint64_t>` 无锁递增 + `mutex` 保护 service map
   - Random：`mt19937` 均匀分布

**→ 学习目标：** 理解"发现→选择→调用"的完整链路。

------

### 第 5 天：protobuf 兼容层 + 线程池

1. **[include/spark_rpc/rpc_channel.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/rpc_channel.h)** + **[src/rpc_channel.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/rpc_channel.cpp)** — 兼容 protobuf 原生调用方式：
   - 实现 `google::protobuf::RpcChannel` 接口
   - `CallMethod` 将 `MethodDescriptor` 桥接到 `RpcClient::CallTyped`
   - `RpcController` 管理序列化/压缩/加密/超时配置
   - 支持用 protobuf 生成的 `Stub` 类发起调用
2. **[include/spark_rpc/thread_pool.h](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/include/spark_rpc/thread_pool.h)** + **[src/thread_pool.cpp](vscode-webview://0g08p79gcbag587db29gguc9hrokhim8di6m5u4ruibldj7ihoju/src/thread_pool.cpp)** — 线程池：
   - `condition_variable` + `notify_one()` 的经典用法
   - `stop_` 原子变量控制优雅退出
   - `Submit()` 返回 `std::future`（通过 `packaged_task`）

**→ 学习目标：** 理解如何兼容 protobuf 生态，以及线程池的标准实现。

------

## 第三阶段：运行与实验（2-3 天）

### Step 1：编译项目



```bash
cd build
cmake .. -DSPARK_RPC_ENABLE_BENCH=ON -DSPARK_RPC_ENABLE_ETCD=ON
make -j$(nproc)
```

### Step 2：按复杂度递增运行示例

| 示例                                    | 学到什么                                |
| --------------------------------------- | --------------------------------------- |
| `bench_example_client` + `bench_server` | 基础编解码管道、handler 注册、CallTyped |
| `channel_example`                       | protobuf Stub 兼容层的用法              |
| `bench_example_cluster`                 | 集群 + 负载均衡的组合                   |
| `bench_etcd_example`                    | 完整的服务注册→发现→调用链路            |

### Step 3：调试观察

用 `gdb` 在关键路径打断点，跟踪一次完整调用：

- `EncodeRequest` 入口 → 观察压缩/加密前后的数据变化
- `TcpServer::onMessage` → 观察粘包处理逻辑
- `RpcClient::Call` → 观察 `condition_variable::wait` 的等待/唤醒

------

## 第四阶段：深入专题（按兴趣选择）

### 专题 A：协议升级与扩展

- 如果要在不破坏兼容性的前提下新增字段，该如何设计？（提示：看 `flags` 和 `reserved` 字段）
- 如何支持流式传输（streaming）？

### 专题 B：性能优化

- 内存池：`EncodeRequest` 中频繁的 std::string 分配如何优化？
- 连接池 vs 单连接复用：当前的设计有什么取舍？
- Hook 点：`rpc_controller.h` 中的 `PreCall/PostCall` 虚函数

### 专题 C：分布式系统

- Etcd lease 的 TTL 设为 10 秒，keepalive 频率如何选择？（提示：看 `etcd_registry.cpp` 中 keepalive 线程的 sleep 间隔）
- 网络分区时会发生什么？如何增加健康检查？

### 专题 D：安全性

- AES-GCM 的 IV 复用会造成灾难，当前如何生成 IV？
- CRC32 只防传输错误不防篡改，如何升级为 HMAC？

------

## 核心文件依赖关系图



```
thread_pool.h ──────────────────────────┐
                                        ↓
protocol.h → codec.h ← compression.h    rpc_server.h ← registry.h
    ↓           ↓        crypto.h            ↓         ← etcd_registry.h
    ↓           ↓    serialization.h         ↓
    ↓           ↓         ↓                  ↓
    └───────────┴─────────┴──────────────────┴──→ rpc_client.h → load_balancer.h
                                                      ↓
                                              rpc_channel.h
                                              rpc_controller.h
```

**阅读建议：** 按上图从底层到高层：先读完左边（协议+编解码），再读右边（服务端+客户端+集群）。

------

## 一句话总结各文件精髓

| 文件                  | 一句话精华                                    |
| --------------------- | --------------------------------------------- |
| `protocol.h/cpp`      | 28 字节帧头，网络字节序，CRC32 校验           |
| `codec.h/cpp`         | 压缩→加密→CRC 的管道模式，**阈值降级**是亮点  |
| `compression.h/cpp`   | Zlib/Zstd 的工厂模式，小于阈值直接跳过        |
| `crypto.h/cpp`        | OpenSSL EVP API 的教科书级用法                |
| `serialization.h/cpp` | 多态序列化器 + 工厂函数                       |
| `rpc_server.h/cpp`    | muduo 回调 + 线程池 + handler 模板注册        |
| `rpc_client.h/cpp`    | condition_variable 阻塞等待 + request_id 匹配 |
| `etcd_registry.h/cpp` | HTTP REST 调 Etcd（不用 gRPC，轻量！）        |
| `load_balancer.h/cpp` | atomic + mt19937，不到 30 行实现              |
| `rpc_channel.h/cpp`   | 桥接 protobuf RpcChannel 生态                 |
| `thread_pool.h/cpp`   | condition_variable + packaged_task + future   |

# Spark-RPC 学习过程

# 第一阶段：概念准备

RPC的核心理念就是像调用本地方法一样调用远程方法。假设客户端要调用服务端的add()函数，真正的数据流如下：

​	客户端把**参数**打包成一个protobuf对象，然后调用protobuf的序列化方法，将其变成一串二进制数据流。这串二进制数据流被塞进`RpcRequest`字段的`payload`中，再套上`FrameHeader`,通过网络传送给服务端。**注意**：`payload`在`FrameHeader`的后面。

​	服务端接收到二进制数据后，将其反序列化后得到**参数**，然后在服务端执行方法，得到返回值后，将返回值打包成protobuf对象，然后序列化成二进制数据。这串二进制数据被塞进`RpcResponse`的`payload`中，返回给客户端。

​	客户端接收到数据后，再反序列化成真是数据，得到返回值。

## 第二阶段：跟随数据流阅读

### 第 1 天：网络协议层（协议设计是 RPC 的灵魂）

1.帧头的结构：

```
// 统一的帧头，网络传输时按固定顺序编码
struct FrameHeader {
    uint16_t magic{0x5250};                            // 协议魔数 'RP'，用于快速校验
    uint8_t version{1};                               // 协议版本，兼容升级预留
    uint8_t flags{0};                                 // 预留标志位，当前未用
    MessageType message_type{MessageType::kRequest};  // 消息类型：请求/响应/心跳
    SerializationType serialization{SerializationType::kProtobuf};  // 序列化方式
    CompressionType compression{CompressionType::kNone};            // 压缩方式
    EncryptionType encryption{EncryptionType::kNone};              // 加密方式
    uint64_t request_id{0};                           // 请求唯一 ID，贯穿请求响应
    uint32_t body_length{0};                          // 帧体长度（字节）
    uint32_t checksum{0};                             // 帧体 CRC32 校验
    uint32_t reserved{0};                             // 预留字段，便于扩展

    // 2 (magic) + 6 字节的单字节字段 + 8 (request_id) + 4 (body_length) + 4 (checksum) + 4 (reserved)
    static constexpr size_t kEncodedSize = 2 + 6 + 8 + 4 + 4 + 4;
};
```

帧格式图如下：

![image-20260622175144303](C:\Users\86156\AppData\Roaming\Typora\typora-user-images\image-20260622175144303.png)

### 第 2 天：编码管道（压缩→加密→校验）

#### bool Compress(CompressionType type, std::string_view input, std::string& output, int level, std::string* error);

输入使用类型string_view，这个类型来自c++17的类模板，专门用于处理对字符串或者字节序列进行只读访问，而无需拷贝数据。效率高

| 特性         | `std::string`                      | `std::string_view`                           |
| :----------- | :--------------------------------- | :------------------------------------------- |
| **所有权**   | 拥有自己的内存，管理数据的生命周期 | **不拥有**内存，只是“看”别人已有的数据       |
| **拷贝开销** | 拷贝时会复制所有字符，开销大       | 拷贝非常廉价，只复制指针和长度（16字节左右） |
| **修改能力** | 可修改内容                         | **只读**，不可修改内容                       |
| **内存分配** | 可能涉及堆内存分配                 | 从不在堆上分配内存                           |
| **生命周期** | 自己管理，随对象销毁而释放         | 依赖外部数据，需要确保外部数据在使用期间有效 |

##### 两次调用output.resize()的原因：

| 第一次 | 分配足够的空间，在调用compress2()函数后，dest_len就已经是实际大小了 |
| ------ | ------------------------------------------------------------ |
| 第二次 | 裁剪到实际大小                                               |

##### 解压缩函数在处理kZlib时使用循环的原因：

解压前无法确定解压后数据的准确大小，而uncompress()函数要求缓冲娶足够大，否则会返回Z_BUF_ERROR，此时就需要扩大缓冲区重试

## services_、service、Endpoint 关系图

```
services_ (unordered_map)
┌─────────────────────────────────────────────────────────┐
│                                                         │
│   key (string)          value (vector<Endpoint>)        │
│  ┌──────────────┐      ┌─────────────────────────┐     │
│  │ "UserService" │ ───→ │ ┌─────────┬──────┐      │     │
│  └──────────────┘      │ │ host    │ port │      │     │
│                        │ │192.168. │ 8080 │      │     │
│                        │ │ 1.10    │      │      │     │
│                        │ └─────────┴──────┘      │     │
│                        │ ┌─────────┬──────┐      │     │
│                        │ │192.168. │ 8080 │      │     │
│                        │ │ 1.11    │      │      │     │
│                        │ └─────────┴──────┘      │     │
│                        └─────────────────────────┘     │
│                                                         │
│   key (string)          value (vector<Endpoint>)        │
│  ┌──────────────┐      ┌─────────────────────────┐     │
│  │"OrderService"│ ───→ │ ┌─────────┬──────┐      │     │
│  └──────────────┘      │ │ 10.0.0. │ 9090 │      │     │
│                        │ │   1     │      │      │     │
│                        │ └─────────┴──────┘      │     │
│                        └─────────────────────────┘     │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

关系：
- `services_`：一个 map，存储所有服务
- `service`：map 的 key，服务名（如 "UserService"）
- `Endpoint`：map 的 value 中的元素，每个服务对应多个 Endpoint（节点）