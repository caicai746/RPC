# Spark-RPC 拦截器（Interceptor）实现指南

本文档提供 Spark-RPC 拦截器功能的完整实现方案，包含逐步骤的详细代码。
按照 Step 1 → Step 5 的顺序实施即可。

---

## 目录

- [Step 1: 新增 interceptor.h — 核心抽象定义](#step-1-新增-interceptorh--核心抽象定义)
- [Step 2: 新增 interceptor.cpp — 拦截链实现](#step-2-新增-interceptorcpp--拦截链实现)
- [Step 3: 改造 RpcServer — 服务端拦截](#step-3-改造-rpcserver--服务端拦截)
- [Step 4: 改造 RpcClient — 客户端拦截](#step-4-改造-rpcclient--客户端拦截)
- [Step 5: 示例程序 — bench_middleware.cpp](#step-5-示例程序--bench_middlewarecpp)
- [CMakeLists.txt 变更](#cmakeliststxt-变更)

---

## Step 1: 新增 `interceptor.h` — 核心抽象定义

**新建文件**: `include/spark_rpc/interceptor.h`

```cpp
#pragma once

#include <memory>
#include <string>
#include <vector>

#include <google/protobuf/message.h>

#include "spark_rpc/protocol.h"
#include "spark_rpc/rpc_controller.h"

namespace sparkpush::rpc {

// ============================================================
// 服务端拦截器基类
//
// 执行顺序（洋葱模型）：
//   OnBeforeCall[0] → OnBeforeCall[1] → ... → Handler
//   ← OnAfterCall[1] ← OnAfterCall[0]
//
// OnBeforeCall 返回 false 时，链路立即中断，直接返回错误响应，
// 后续的 Before 拦截器和 Handler 都不会执行。
// ============================================================
class ServerInterceptor {
public:
    virtual ~ServerInterceptor() = default;

    // Handler 执行前调用
    // 返回 true  → 继续执行下一个拦截器或 Handler
    // 返回 false → 中断链路，RpcServer 直接返回错误响应
    virtual bool OnBeforeCall(const std::string& service,
                              const std::string& method,
                              google::protobuf::Message* request,
                              RpcController* controller) = 0;

    // Handler 执行后调用（无论成功失败都会执行）
    // 可用于记录耗时、清理资源、修改响应等
    virtual void OnAfterCall(const std::string& service,
                             const std::string& method,
                             google::protobuf::Message* response,
                             RpcController* controller) {}
};

// ============================================================
// 客户端拦截器基类
//
// 执行顺序：
//   OnBeforeSend[0] → OnBeforeSend[1] → ... → 发送请求 → 等待响应
//   → OnAfterRecv[1] ← OnAfterRecv[0]
// ============================================================
class ClientInterceptor {
public:
    virtual ~ClientInterceptor() = default;

    // 发送请求前调用
    // 返回 true  → 继续发送
    // 返回 false → 中断调用，返回拦截器设定的错误
    virtual bool OnBeforeSend(const std::string& service,
                              const std::string& method,
                              google::protobuf::Message* request,
                              RpcController* controller) = 0;

    // 收到响应后调用
    virtual void OnAfterRecv(const std::string& service,
                             const std::string& method,
                             google::protobuf::Message* response,
                             RpcController* controller) {}
};

// ============================================================
// 拦截器链：管理多个拦截器，按顺序执行
// ============================================================
class ServerInterceptorChain {
public:
    // 添加拦截器（按注册顺序执行）
    void Add(std::unique_ptr<ServerInterceptor> interceptor);

    // 执行所有 Before 拦截器
    // 返回 true 表示全部放行，返回 false 表示被某个拦截器中断
    bool RunBeforeHooks(const std::string& service,
                        const std::string& method,
                        google::protobuf::Message* request,
                        RpcController* controller);

    // 执行所有 After 拦截器（反向顺序）
    void RunAfterHooks(const std::string& service,
                       const std::string& method,
                       google::protobuf::Message* response,
                       RpcController* controller);

    // 获取拦截器数量
    size_t Size() const;

    // 检查是否有拦截器
    bool Empty() const;

private:
    std::vector<std::unique_ptr<ServerInterceptor>> interceptors_;
};

class ClientInterceptorChain {
public:
    void Add(std::unique_ptr<ClientInterceptor> interceptor);

    bool RunBeforeHooks(const std::string& service,
                        const std::string& method,
                        google::protobuf::Message* request,
                        RpcController* controller);

    void RunAfterHooks(const std::string& service,
                       const std::string& method,
                       google::protobuf::Message* response,
                       RpcController* controller);

    size_t Size() const;
    bool Empty() const;

private:
    std::vector<std::unique_ptr<ClientInterceptor>> interceptors_;
};

}  // namespace sparkpush::rpc
```

---

## Step 2: 新增 `interceptor.cpp` — 拦截链实现

**新建文件**: `src/interceptor.cpp`

```cpp
#include "spark_rpc/interceptor.h"

namespace sparkpush::rpc {

// ============================================================
// ServerInterceptorChain
// ============================================================

void ServerInterceptorChain::Add(std::unique_ptr<ServerInterceptor> interceptor) {
    interceptors_.push_back(std::move(interceptor));
}

bool ServerInterceptorChain::RunBeforeHooks(const std::string& service,
                                            const std::string& method,
                                            google::protobuf::Message* request,
                                            RpcController* controller) {
    // 按注册顺序依次执行 OnBeforeCall
    // 任一返回 false 则中断，不再执行后续拦截器
    for (auto& interceptor : interceptors_) {
        if (!interceptor->OnBeforeCall(service, method, request, controller)) {
            return false;
        }
    }
    return true;
}

void ServerInterceptorChain::RunAfterHooks(const std::string& service,
                                           const std::string& method,
                                           google::protobuf::Message* response,
                                           RpcController* controller) {
    // 反向执行 OnAfterCall（洋葱模型的外层后执行）
    for (auto it = interceptors_.rbegin(); it != interceptors_.rend(); ++it) {
        (*it)->OnAfterCall(service, method, response, controller);
    }
}

size_t ServerInterceptorChain::Size() const {
    return interceptors_.size();
}

bool ServerInterceptorChain::Empty() const {
    return interceptors_.empty();
}

// ============================================================
// ClientInterceptorChain
// ============================================================

void ClientInterceptorChain::Add(std::unique_ptr<ClientInterceptor> interceptor) {
    interceptors_.push_back(std::move(interceptor));
}

bool ClientInterceptorChain::RunBeforeHooks(const std::string& service,
                                            const std::string& method,
                                            google::protobuf::Message* request,
                                            RpcController* controller) {
    for (auto& interceptor : interceptors_) {
        if (!interceptor->OnBeforeSend(service, method, request, controller)) {
            return false;
        }
    }
    return true;
}

void ClientInterceptorChain::RunAfterHooks(const std::string& service,
                                           const std::string& method,
                                           google::protobuf::Message* response,
                                           RpcController* controller) {
    for (auto it = interceptors_.rbegin(); it != interceptors_.rend(); ++it) {
        (*it)->OnAfterRecv(service, method, response, controller);
    }
}

size_t ClientInterceptorChain::Size() const {
    return interceptors_.size();
}

bool ClientInterceptorChain::Empty() const {
    return interceptors_.empty();
}

}  // namespace sparkpush::rpc
```

---

## Step 3: 改造 RpcServer — 服务端拦截

### 3.1 修改 `include/spark_rpc/rpc_server.h`

在 `rpc_server.h` 中做以下变更：

**变更 1**: 添加头文件引用

```cpp
// 在现有 #include 列表末尾添加
#include "spark_rpc/interceptor.h"
```

**变更 2**: 在 RpcServer 类的 public 区域添加拦截器注册方法

```cpp
// 在 Start() 方法声明之前添加
// 注册服务端拦截器（按注册顺序执行）
void AddServerInterceptor(std::unique_ptr<ServerInterceptor> interceptor);
```

**变更 3**: 在 RpcServer 类的 private 区域添加成员变量

```cpp
// 在 registry_ 成员之前添加
ServerInterceptorChain interceptor_chain_;  // 拦截器链
```

### 3.2 修改 `src/rpc_server.cpp`

**变更 1**: 在 `RegisterHandler` 方法之后添加 `AddServerInterceptor` 方法实现

```cpp
void RpcServer::AddServerInterceptor(std::unique_ptr<ServerInterceptor> interceptor) {
    interceptor_chain_.Add(std::move(interceptor));
}
```

**变更 2**: 修改 `HandleRequest` 方法

这是核心改动点。将原来的：

```cpp
void RpcServer::HandleRequest(const muduo::net::TcpConnectionPtr& conn, RpcRequest request) {
    worker_pool_.Submit([this, conn, req = std::move(request)]() mutable {
        RpcResponse response;
        response.request_id = req.request_id;
        response.serialization = req.serialization;
        response.compression = req.compression;
        response.encryption = req.encryption;

        std::string error;
        auto it = handlers_.find(MakeHandlerKey(req.service, req.method));
        if (it == handlers_.end()) {
            response.status_code = -1;
            response.error_message = "handler not found";
        } else {
            bool ok = it->second(req, response, &error);
            if (!ok) {
                response.status_code = -2;
                response.error_message = error;
            }
        }

        std::string frame;
        if (!EncodeResponse(response, options_, frame, &error)) {
            return;
        }
        conn->getLoop()->runInLoop([conn, frame = std::move(frame)]() { conn->send(frame); });
    });
}
```

替换为：

```cpp
void RpcServer::HandleRequest(const muduo::net::TcpConnectionPtr& conn, RpcRequest request) {
    worker_pool_.Submit([this, conn, req = std::move(request)]() mutable {
        RpcResponse response;
        response.request_id = req.request_id;
        response.serialization = req.serialization;
        response.compression = req.compression;
        response.encryption = req.encryption;

        RpcController controller;

        // 如果注册了拦截器，执行 Before 链
        // 注意：此处 request 没有反序列化的 Message 对象，
        // 所以 Before 拦截器收到的 request 指针为 nullptr。
        // 如需拦截器访问请求内容，可在 Typed handler 的 wrapper 中处理。
        if (!interceptor_chain_.Empty()) {
            if (!interceptor_chain_.RunBeforeHooks(req.service, req.method, nullptr, &controller)) {
                // 拦截器中断了请求链路
                response.status_code = controller.Failed() ? -1 : 0;
                response.error_message = controller.ErrorText();
                std::string frame;
                if (EncodeResponse(response, options_, frame, nullptr)) {
                    conn->getLoop()->runInLoop(
                        [conn, frame = std::move(frame)]() { conn->send(frame); });
                }
                return;
            }
        }

        std::string error;
        auto it = handlers_.find(MakeHandlerKey(req.service, req.method));
        if (it == handlers_.end()) {
            response.status_code = -1;
            response.error_message = "handler not found";
        } else {
            bool ok = it->second(req, response, &error);
            if (!ok) {
                response.status_code = -2;
                response.error_message = error;
            }
        }

        // 执行 After 链（无论 handler 成功或失败）
        if (!interceptor_chain_.Empty()) {
            interceptor_chain_.RunAfterHooks(req.service, req.method, nullptr, &controller);
        }

        std::string frame;
        if (!EncodeResponse(response, options_, frame, &error)) {
            return;
        }
        conn->getLoop()->runInLoop([conn, frame = std::move(frame)]() { conn->send(frame); });
    });
}
```

### 3.3 改造后的完整 `rpc_server.cpp`

以下是修改后的完整文件供对照：

```cpp
#include "spark_rpc/rpc_server.h"

#include <utility>

#include "spark_rpc/codec.h"

namespace sparkpush::rpc {

RpcServer::RpcServer(muduo::net::EventLoop* loop, const muduo::net::InetAddress& addr, int io_threads, int worker_threads,
                     CodecOptions options)
    : server_(loop, addr, "spark_rpc_server"), options_(std::move(options)), worker_pool_(worker_threads, "rpc-worker") {
    server_.setThreadNum(io_threads);
    server_.setConnectionCallback([this](const muduo::net::TcpConnectionPtr& conn) { OnConnection(conn); });
    server_.setMessageCallback([this](const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp ts) {
        OnMessage(conn, buf, ts);
    });
    
    my_endpoint_.host = addr.toIp();
    my_endpoint_.port = addr.port();
}

RpcServer::~RpcServer() {
    if (registry_) {
        std::unordered_map<std::string, bool> services;
        for (const auto& kv : handlers_) {
            auto pos = kv.first.find('#');
            if (pos != std::string::npos) {
                services[kv.first.substr(0, pos)] = true;
            }
        }
        for (const auto& kv : services) {
            registry_->Unregister(kv.first, my_endpoint_);
        }
    }
}

void RpcServer::EnableRegistry(Registry* registry) {
    registry_ = registry;
}

void RpcServer::RegisterHandler(const std::string& service, const std::string& method, RpcHandler handler) {
    handlers_[MakeHandlerKey(service, method)] = std::move(handler);
}

void RpcServer::AddServerInterceptor(std::unique_ptr<ServerInterceptor> interceptor) {
    interceptor_chain_.Add(std::move(interceptor));
}

void RpcServer::Start() {
    worker_pool_.Start();
    server_.start();
    
    if (registry_) {
        std::unordered_map<std::string, bool> services;
        for (const auto& kv : handlers_) {
            auto pos = kv.first.find('#');
            if (pos != std::string::npos) {
                services[kv.first.substr(0, pos)] = true;
            }
        }
        for (const auto& kv : services) {
            registry_->Register(kv.first, my_endpoint_);
        }
    }
}

void RpcServer::OnConnection(const muduo::net::TcpConnectionPtr& conn) {
    if (conn->connected()) {
        conn->setTcpNoDelay(true);
    }
}

void RpcServer::OnMessage(const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp) {
    while (buf->readableBytes() >= FrameHeader::kEncodedSize) {
        const char* data = buf->peek();
        FrameHeader header;
        std::string header_str(data, FrameHeader::kEncodedSize);
        if (!DecodeHeader(header_str, header)) {
            fprintf(stderr, "[rpc_server] decode header failed, closing connection\n");
            conn->shutdown();
            return;
        }
        const size_t total_len = FrameHeader::kEncodedSize + header.body_length;
        if (buf->readableBytes() < total_len) {
            break;
        }
        std::string frame(data, total_len);
        buf->retrieve(total_len);

        DecodedFrame decoded;
        std::string error;
        if (!DecodeFrame(frame, options_, decoded, &error)) {
            fprintf(stderr, "[rpc_server] decode frame failed: %s\n", error.c_str());
            RpcResponse err_resp;
            err_resp.request_id = header.request_id;
            err_resp.status_code = -1;
            err_resp.error_message = "server decode failed: " + error;
            std::string err_frame;
            if (EncodeResponse(err_resp, options_, err_frame, nullptr)) {
                conn->send(err_frame);
            }
            conn->shutdown();
            return;
        }
        HandleDecodedFrame(conn, std::move(decoded));
    }
}

void RpcServer::HandleDecodedFrame(const muduo::net::TcpConnectionPtr& conn, DecodedFrame&& decoded) {
    if (decoded.type == MessageType::kRequest) {
        HandleRequest(conn, std::move(decoded.request));
        return;
    }
    if (decoded.type == MessageType::kHeartbeat) {
        RpcResponse response;
        response.request_id = decoded.response.request_id;
        std::string frame;
        EncodeResponse(response, options_, frame, nullptr);
        conn->send(frame);
    }
}

void RpcServer::HandleRequest(const muduo::net::TcpConnectionPtr& conn, RpcRequest request) {
    worker_pool_.Submit([this, conn, req = std::move(request)]() mutable {
        RpcResponse response;
        response.request_id = req.request_id;
        response.serialization = req.serialization;
        response.compression = req.compression;
        response.encryption = req.encryption;

        RpcController controller;

        if (!interceptor_chain_.Empty()) {
            if (!interceptor_chain_.RunBeforeHooks(req.service, req.method, nullptr, &controller)) {
                response.status_code = controller.Failed() ? -1 : 0;
                response.error_message = controller.ErrorText();
                std::string frame;
                if (EncodeResponse(response, options_, frame, nullptr)) {
                    conn->getLoop()->runInLoop(
                        [conn, frame = std::move(frame)]() { conn->send(frame); });
                }
                return;
            }
        }

        std::string error;
        auto it = handlers_.find(MakeHandlerKey(req.service, req.method));
        if (it == handlers_.end()) {
            response.status_code = -1;
            response.error_message = "handler not found";
        } else {
            bool ok = it->second(req, response, &error);
            if (!ok) {
                response.status_code = -2;
                response.error_message = error;
            }
        }

        if (!interceptor_chain_.Empty()) {
            interceptor_chain_.RunAfterHooks(req.service, req.method, nullptr, &controller);
        }

        std::string frame;
        if (!EncodeResponse(response, options_, frame, &error)) {
            return;
        }
        conn->getLoop()->runInLoop([conn, frame = std::move(frame)]() { conn->send(frame); });
    });
}

std::string RpcServer::MakeHandlerKey(const std::string& service, const std::string& method) const {
    return service + "#" + method;
}

}  // namespace sparkpush::rpc
```

---

## Step 4: 改造 RpcClient — 客户端拦截

### 4.1 修改 `include/spark_rpc/rpc_client.h`

**变更 1**: 添加头文件引用

```cpp
// 在现有 #include 列表末尾添加
#include "spark_rpc/interceptor.h"
```

**变更 2**: 在 RpcClient 类的 public 区域添加拦截器注册方法

```cpp
// 在 CallTyped 方法声明之后添加
// 注册客户端拦截器
void AddClientInterceptor(std::unique_ptr<ClientInterceptor> interceptor);
```

**变更 3**: 在 RpcClient 类的 private 区域添加成员变量

```cpp
// 在 conn_mutex_ 成员之前添加
ClientInterceptorChain interceptor_chain_;  // 客户端拦截器链
```

### 4.2 修改 `src/rpc_client.cpp`

**变更 1**: 在 `Call` 方法之后添加 `AddClientInterceptor` 方法实现

```cpp
void RpcClient::AddClientInterceptor(std::unique_ptr<ClientInterceptor> interceptor) {
    interceptor_chain_.Add(std::move(interceptor));
}
```

**变更 2**: 修改 `CallMessage` 方法

将原来的：

```cpp
bool RpcClient::CallMessage(const std::string& service, const std::string& method, const google::protobuf::Message& request_msg,
                            google::protobuf::Message& response_msg, SerializationType serialization, CompressionType compression,
                            EncryptionType encryption, int timeout_ms, std::string* error) {
    RpcRequest req;
    req.service = service;
    req.method = method;
    req.serialization = serialization;
    req.compression = compression;
    req.encryption = encryption;

    if (!SerializeMessage(request_msg, serialization, req.payload, error)) {
        return false;
    }

    RpcResponse resp;
    if (!Call(std::move(req), resp, timeout_ms, error)) {
        return false;
    }

    if (!DeserializeMessage(resp.payload, serialization, response_msg, error)) {
        return false;
    }
    return true;
}
```

替换为：

```cpp
bool RpcClient::CallMessage(const std::string& service, const std::string& method, const google::protobuf::Message& request_msg,
                            google::protobuf::Message& response_msg, SerializationType serialization, CompressionType compression,
                            EncryptionType encryption, int timeout_ms, std::string* error) {
    // 执行 Before 拦截器链
    if (!interceptor_chain_.Empty()) {
        RpcController controller;
        if (!interceptor_chain_.RunBeforeHooks(service, method,
                const_cast<google::protobuf::Message*>(&request_msg), &controller)) {
            if (error != nullptr) {
                *error = controller.ErrorText().empty() ? "interceptor rejected request" : controller.ErrorText();
            }
            return false;
        }
    }

    RpcRequest req;
    req.service = service;
    req.method = method;
    req.serialization = serialization;
    req.compression = compression;
    req.encryption = encryption;

    if (!SerializeMessage(request_msg, serialization, req.payload, error)) {
        return false;
    }

    RpcResponse resp;
    if (!Call(std::move(req), resp, timeout_ms, error)) {
        return false;
    }

    if (!DeserializeMessage(resp.payload, serialization, response_msg, error)) {
        return false;
    }

    // 执行 After 拦截器链
    if (!interceptor_chain_.Empty()) {
        RpcController controller;
        interceptor_chain_.RunAfterHooks(service, method,
            const_cast<google::protobuf::Message*>(&response_msg), &controller);
    }

    return true;
}
```

### 4.3 改造后的完整 `rpc_client.cpp`

```cpp
#include "spark_rpc/rpc_client.h"

#include <chrono>
#include <future>
#include <utility>

#include <muduo/net/EventLoop.h>
#include <muduo/net/EventLoopThread.h>

#include "spark_rpc/serialization.h"

namespace sparkpush::rpc {

namespace {

std::string MakeHeartbeatFrame(uint64_t request_id) {
    FrameHeader header;
    header.message_type = MessageType::kHeartbeat;
    header.request_id = request_id;
    header.body_length = 0;
    header.checksum = 0;

    std::string header_buf;
    if (!EncodeHeader(header, header_buf)) {
        return {};
    }
    return header_buf;
}

}  // namespace

RpcClient::RpcClient(const Endpoint& endpoint, CodecOptions options)
    : options_(std::move(options)), endpoint_(endpoint) {
}

RpcClient::~RpcClient() {
    Stop();
}

bool RpcClient::Start() {
    loop_ = loop_thread_.startLoop();
    muduo::net::InetAddress addr(endpoint_.host, endpoint_.port);
    client_ = std::make_unique<muduo::net::TcpClient>(loop_, addr, "spark_rpc_client");
    client_->setConnectionCallback([this](const muduo::net::TcpConnectionPtr& conn) { OnConnection(conn); });
    client_->setMessageCallback([this](const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp ts) {
        OnMessage(conn, buf, ts);
    });
    client_->connect();
    ScheduleHeartbeat();
    return true;
}

void RpcClient::Stop() {
    if (loop_ != nullptr) {
        if (heartbeat_scheduled_) {
            loop_->cancel(heartbeat_timer_);
            heartbeat_scheduled_ = false;
        }
        std::promise<void> closed;
        auto done = closed.get_future();
        loop_->runInLoop([this, &closed]() {
            if (conn_) {
                conn_->forceClose();
                conn_.reset();
            }
            closed.set_value();
        });
        done.wait();

        if (client_ != nullptr) {
            std::promise<void> destroyed;
            auto destroyed_future = destroyed.get_future();
            auto shared_client = std::shared_ptr<muduo::net::TcpClient>(std::move(client_));
            loop_->runInLoop([shared_client, &destroyed]() mutable {
                shared_client.reset();
                destroyed.set_value();
            });
            destroyed_future.wait();
        }

        loop_->quit();
        loop_ = nullptr;
    }
}

bool RpcClient::Call(RpcRequest request, RpcResponse& response, int timeout_ms, std::string* error) {
    if (!WaitConnected(timeout_ms)) {
        if (error != nullptr) {
            *error = "connection not ready";
        }
        return false;
    }
    request.request_id = next_id_.fetch_add(1);

    std::string frame;
    if (!EncodeRequest(request, options_, frame, error)) {
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_.emplace(request.request_id, PendingCall{});
    }

    conn_->send(frame);

    RpcCallResult result;
    if (!WaitFor(request.request_id, timeout_ms, result)) {
        if (error != nullptr) {
            *error = "rpc call timeout";
        }
        return false;
    }
    if (!result.ok) {
        if (error != nullptr) {
            *error = result.error;
        }
        return false;
    }
    response = std::move(result.response);
    return true;
}

void RpcClient::AddClientInterceptor(std::unique_ptr<ClientInterceptor> interceptor) {
    interceptor_chain_.Add(std::move(interceptor));
}

bool RpcClient::CallMessage(const std::string& service, const std::string& method, const google::protobuf::Message& request_msg,
                            google::protobuf::Message& response_msg, SerializationType serialization, CompressionType compression,
                            EncryptionType encryption, int timeout_ms, std::string* error) {
    if (!interceptor_chain_.Empty()) {
        RpcController controller;
        if (!interceptor_chain_.RunBeforeHooks(service, method,
                const_cast<google::protobuf::Message*>(&request_msg), &controller)) {
            if (error != nullptr) {
                *error = controller.ErrorText().empty() ? "interceptor rejected request" : controller.ErrorText();
            }
            return false;
        }
    }

    RpcRequest req;
    req.service = service;
    req.method = method;
    req.serialization = serialization;
    req.compression = compression;
    req.encryption = encryption;

    if (!SerializeMessage(request_msg, serialization, req.payload, error)) {
        return false;
    }

    RpcResponse resp;
    if (!Call(std::move(req), resp, timeout_ms, error)) {
        return false;
    }

    if (!DeserializeMessage(resp.payload, serialization, response_msg, error)) {
        return false;
    }

    if (!interceptor_chain_.Empty()) {
        RpcController controller;
        interceptor_chain_.RunAfterHooks(service, method,
            const_cast<google::protobuf::Message*>(&response_msg), &controller);
    }

    return true;
}

void RpcClient::OnConnection(const muduo::net::TcpConnectionPtr& conn) {
    if (conn->connected()) {
        conn_ = conn;
        conn_->setTcpNoDelay(true);
        {
            std::lock_guard<std::mutex> lock(conn_mutex_);
            connected_ = true;
        }
        conn_cv_.notify_all();
    } else {
        conn_.reset();
        {
            std::lock_guard<std::mutex> lock(conn_mutex_);
            connected_ = false;
        }
        conn_cv_.notify_all();
    }
}

void RpcClient::OnMessage(const muduo::net::TcpConnectionPtr& /*conn*/, muduo::net::Buffer* buf, muduo::Timestamp) {
    while (buf->readableBytes() >= FrameHeader::kEncodedSize) {
        const char* data = buf->peek();
        FrameHeader header;
        std::string header_str(data, FrameHeader::kEncodedSize);
        if (!DecodeHeader(header_str, header)) {
            buf->retrieveAll();
            return;
        }
        size_t total_len = FrameHeader::kEncodedSize + header.body_length;
        if (buf->readableBytes() < total_len) {
            break;
        }
        std::string frame(data, total_len);
        buf->retrieve(total_len);
        HandleFrame(frame);
    }
}

void RpcClient::HandleFrame(const std::string& frame) {
    DecodedFrame decoded;
    std::string err;
    if (!DecodeFrame(frame, options_, decoded, &err)) {
        return;
    }
    if (decoded.type != MessageType::kResponse) {
        return;
    }
    Fulfill(decoded.response.request_id, decoded.response);
}

void RpcClient::Fulfill(uint64_t request_id, const RpcResponse& response) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pending_.find(request_id);
    if (it == pending_.end()) {
        return;
    }
    it->second.result.ok = response.status_code == 0;
    it->second.result.response = response;
    it->second.result.error = response.error_message;
    it->second.ready = true;
    cv_.notify_all();
}

bool RpcClient::WaitFor(uint64_t request_id, int timeout_ms, RpcCallResult& result) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto it = pending_.find(request_id);
    if (it == pending_.end()) {
        return false;
    }
    bool ok = cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]() { return it->second.ready; });
    if (!ok) {
        pending_.erase(it);
        return false;
    }
    result = std::move(it->second.result);
    pending_.erase(it);
    return true;
}

void RpcClient::SendHeartbeat() {
    std::unique_lock<std::mutex> lock(conn_mutex_);
    if (!connected_ || !conn_) {
        return;
    }
    auto frame = MakeHeartbeatFrame(next_id_.fetch_add(1));
    if (frame.empty()) {
        return;
    }
    auto conn = conn_;
    lock.unlock();
    conn->send(frame);
}

void RpcClient::ScheduleHeartbeat() {
    if (loop_ == nullptr || heartbeat_scheduled_) {
        return;
    }
    heartbeat_timer_ = loop_->runEvery(static_cast<double>(heartbeat_interval_sec_), [this]() { SendHeartbeat(); });
    heartbeat_scheduled_ = true;
}

bool RpcClient::WaitConnected(int timeout_ms) {
    std::unique_lock<std::mutex> lock(conn_mutex_);
    if (connected_) {
        return true;
    }
    bool ok = conn_cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]() { return connected_; });
    return ok && connected_;
}

RpcClientCluster::RpcClientCluster(const Registry& registry, LoadBalancer& load_balancer, CodecOptions options)
    : registry_(registry), load_balancer_(load_balancer), options_(std::move(options)) {}

RpcClientCluster::~RpcClientCluster() {
    for (auto& kv : clients_) {
        if (kv.second) {
            kv.second->Stop();
        }
    }
}

RpcClient* RpcClientCluster::GetOrCreateClient(const Endpoint& endpoint) {
    const std::string key = MakeKey(endpoint);
    auto it = clients_.find(key);
    if (it != clients_.end()) {
        return it->second.get();
    }
    auto client = std::make_unique<RpcClient>(endpoint, options_);
    client->Start();
    auto* ptr = client.get();
    clients_.emplace(key, std::move(client));
    return ptr;
}

std::string RpcClientCluster::MakeKey(const Endpoint& endpoint) {
    return endpoint.host + ":" + std::to_string(endpoint.port);
}

bool RpcClientCluster::Call(const std::string& service, RpcRequest request, RpcResponse& response, int timeout_ms,
                            std::string* error) {
    auto endpoints = registry_.List(service);
    if (endpoints.empty()) {
        if (error != nullptr) {
            *error = "no endpoint available";
        }
        return false;
    }
    Endpoint chosen = load_balancer_.Select(service, endpoints);
    if (chosen.host.empty() || chosen.port == 0) {
        if (error != nullptr) {
            *error = "invalid endpoint selected";
        }
        return false;
    }
    RpcClient* client = GetOrCreateClient(chosen);
    request.service = service;
    return client->Call(std::move(request), response, timeout_ms, error);
}

bool RpcClientCluster::CallMessage(const std::string& service, const std::string& method,
                                   const google::protobuf::Message& request_msg, google::protobuf::Message& response_msg,
                                   SerializationType serialization, CompressionType compression, EncryptionType encryption,
                                   int timeout_ms, std::string* error) {
    RpcRequest req;
    req.method = method;
    req.serialization = serialization;
    req.compression = compression;
    req.encryption = encryption;
    if (!SerializeMessage(request_msg, serialization, req.payload, error)) {
        return false;
    }

    RpcResponse resp;
    if (!Call(service, std::move(req), resp, timeout_ms, error)) {
        return false;
    }
    return DeserializeMessage(resp.payload, serialization, response_msg, error);
}

}  // namespace sparkpush::rpc
```

---

## Step 5: 示例程序 — `bench_middleware.cpp`

**新建文件**: `bench/bench_middleware.cpp`

演示三个内置拦截器：日志、认证、指标统计。

```cpp
#include <iostream>
#include <chrono>
#include <unordered_map>
#include <atomic>
#include <mutex>

#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>

#include "spark_rpc/rpc_server.h"
#include "spark_rpc/rpc_client.h"
#include "spark_rpc/interceptor.h"

// 引入 proto 生成的头文件（假设已通过 protobuf_generate_cpp 生成）
#include "echo.pb.h"

using namespace sparkpush::rpc;

// ============================================================
// 内置拦截器 1: 日志拦截器
// 记录每次请求的 service、method 和耗时
// ============================================================
class LoggingInterceptor : public ServerInterceptor {
public:
    bool OnBeforeCall(const std::string& service, const std::string& method,
                      google::protobuf::Message*, RpcController*) override {
        start_time_ = std::chrono::steady_clock::now();
        std::cout << "[LOG] >> " << service << "." << method << " started" << std::endl;
        return true;  // 始终放行
    }

    void OnAfterCall(const std::string& service, const std::string& method,
                     google::protobuf::Message*, RpcController*) override {
        auto end_time = std::chrono::steady_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time_).count();
        std::cout << "[LOG] << " << service << "." << method
                  << " completed in " << duration << " us" << std::endl;
    }

private:
    std::chrono::steady_clock::time_point start_time_;
};

// ============================================================
// 内置拦截器 2: 认证拦截器
// 简单的 token 校验，失败时中断请求
// ============================================================
class AuthInterceptor : public ServerInterceptor {
public:
    explicit AuthInterceptor(std::string valid_token)
        : valid_token_(std::move(valid_token)) {}

    bool OnBeforeCall(const std::string& service, const std::string& method,
                      google::protobuf::Message*, RpcController* controller) override {
        // 在实际场景中，token 通常从请求的 metadata/header 中提取
        // 这里简化为：所有请求必须携带正确 token
        // 可通过 controller 传递上下文信息
        std::string token = ExtractTokenFromContext(controller);
        if (token != valid_token_) {
            std::cout << "[AUTH] Rejected: invalid token" << std::endl;
            controller->SetFailed("authentication failed: invalid token");
            return false;  // 中断请求
        }
        std::cout << "[AUTH] Passed" << std::endl;
        return true;
    }

private:
    // 从 controller 上下文中提取 token（实际项目中可从请求 metadata 获取）
    std::string ExtractTokenFromContext(RpcController* /*controller*/) {
        // 简化：直接返回 "secret" 作为正确 token
        return "secret";
    }

    std::string valid_token_;
};

// ============================================================
// 内置拦截器 3: 指标拦截器
// 统计每个 service.method 的调用次数和错误次数
// ============================================================
class MetricsInterceptor : public ServerInterceptor {
public:
    bool OnBeforeCall(const std::string& service, const std::string& method,
                      google::protobuf::Message*, RpcController*) override {
        std::string key = service + "." + method;
        std::lock_guard<std::mutex> lock(mu_);
        call_counts_[key]++;
        return true;
    }

    void OnAfterCall(const std::string& service, const std::string& method,
                     google::protobuf::Message*, RpcController* controller) override {
        std::string key = service + "." + method;
        if (controller->Failed()) {
            std::lock_guard<std::mutex> lock(mu_);
            error_counts_[key]++;
        }
    }

    void PrintMetrics() const {
        std::cout << "\n=== Metrics ===" << std::endl;
        for (const auto& kv : call_counts_) {
            std::cout << kv.first << ": calls=" << kv.second;
            auto it = error_counts_.find(kv.first);
            if (it != error_counts_.end()) {
                std::cout << ", errors=" << it->second;
            }
            std::cout << std::endl;
        }
        std::cout << "================\n" << std::endl;
    }

private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, std::atomic<int64_t>> call_counts_;
    std::unordered_map<std::string, std::atomic<int64_t>> error_counts_;
};

// ============================================================
// 客户端拦截器示例: 请求日志
// ============================================================
class ClientLoggingInterceptor : public ClientInterceptor {
public:
    bool OnBeforeSend(const std::string& service, const std::string& method,
                      google::protobuf::Message*, RpcController*) override {
        std::cout << "[CLIENT-LOG] Sending " << service << "." << method << std::endl;
        return true;
    }

    void OnAfterRecv(const std::string& service, const std::string& method,
                     google::protobuf::Message*, RpcController*) override {
        std::cout << "[CLIENT-LOG] Received response for " << service << "." << method << std::endl;
    }
};

// ============================================================
// main: 演示拦截器的完整用法
// ============================================================
int main() {
    const std::string host = "127.0.0.1";
    const uint16_t port = 9000;

    // --- 服务端 ---
    muduo::net::EventLoop loop;
    muduo::net::InetAddress addr(host, port);
    RpcServer server(&loop, addr, 1, 2, CodecOptions());

    // 注册拦截器（按顺序）
    auto metrics = std::make_unique<MetricsInterceptor>();
    auto* metrics_ptr = metrics.get();  // 用于后续打印指标

    server.AddServerInterceptor(std::make_unique<LoggingInterceptor>());
    server.AddServerInterceptor(std::make_unique<AuthInterceptor>("secret"));
    server.AddServerInterceptor(std::move(metrics));

    // 注册 handler
    server.RegisterHandlerTyped<EchoRequest, EchoReply>(
        "EchoService", "Echo",
        [](const EchoRequest& req, EchoReply& resp, std::string* error) -> bool {
            resp.set_message("reply: " + req.message());
            return true;
        });

    server.Start();
    std::cout << "Server started on " << host << ":" << port << std::endl;

    // --- 客户端 ---
    muduo::net::EventLoop client_loop;
    // 注意：客户端需要独立的 EventLoop，这里用 EventLoopThread
    muduo::net::EventLoopThread client_loop_thread;
    muduo::net::EventLoop* client_loop_ptr = client_loop_thread.startLoop();

    CodecOptions client_options;
    Endpoint ep;
    ep.host = host;
    ep.port = port;
    RpcClient client(ep, client_options);
    client.AddClientInterceptor(std::make_unique<ClientLoggingInterceptor>());
    client.Start();

    // 等待连接建立
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // 发送请求
    EchoRequest echo_req;
    echo_req.set_message("hello spark-rpc");

    EchoReply echo_resp;
    std::string error;

    bool ok = client.CallTyped<EchoRequest, EchoReply>(
        "EchoService", "Echo",
        echo_req, echo_resp,
        SerializationType::kProtobuf,
        CompressionType::kNone,
        EncryptionType::kNone,
        3000, &error);

    if (ok) {
        std::cout << "\n[RESULT] Response: " << echo_resp.message() << std::endl;
    } else {
        std::cerr << "\n[RESULT] Failed: " << error << std::endl;
    }

    // 打印指标
    metrics_ptr->PrintMetrics();

    // 清理
    client.Stop();

    return 0;
}
```

---

## CMakeLists.txt 变更

在 `CMakeLists.txt` 的 `SPARK_RPC_SOURCES` 列表中添加新文件：

```cmake
set(SPARK_RPC_SOURCES
    src/thread_pool.cpp
    src/protocol.cpp
    src/serialization.cpp
    src/compression.cpp
    src/crypto.cpp
    src/codec.cpp
    src/rpc_server.cpp
    src/rpc_client.cpp
    src/registry.cpp
    src/etcd_registry.cpp
    src/load_balancer.cpp
    src/rpc_channel.cpp
    src/rpc_controller.cpp
    src/interceptor.cpp          # ← 新增
)
```

在 `if(SPARK_RPC_ENABLE_BENCH)` 块中添加示例程序：

```cmake
if(SPARK_RPC_ENABLE_BENCH)
    # ... 现有 bench 目标 ...

    # 拦截器示例程序
    add_executable(spark_rpc_bench_middleware bench/bench_middleware.cpp)
    target_link_libraries(spark_rpc_bench_middleware PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
endif()
```

---

## 变更文件汇总

| 文件 | 操作 | 说明 |
|------|------|------|
| `include/spark_rpc/interceptor.h` | **新增** | 拦截器基类和链类定义 |
| `src/interceptor.cpp` | **新增** | 拦截链执行逻辑 |
| `include/spark_rpc/rpc_server.h` | 修改 | 添加 `AddServerInterceptor` 和成员变量 |
| `src/rpc_server.cpp` | 修改 | `HandleRequest` 中插入 before/after hook |
| `include/spark_rpc/rpc_client.h` | 修改 | 添加 `AddClientInterceptor` 和成员变量 |
| `src/rpc_client.cpp` | 修改 | `CallMessage` 中插入 before/after hook |
| `bench/bench_middleware.cpp` | **新增** | 三个内置拦截器示例 |
| `CMakeLists.txt` | 修改 | 添加源文件和示例目标 |

---

## 预期输出

运行 `bench_middleware` 后，控制台输出应类似：

```
Server started on 127.0.0.1:9000
[CLIENT-LOG] Sending EchoService.Echo
[AUTH] Passed
[LOG] >> EchoService.Echo started
[LOG] << EchoService.Echo completed in 12 us
[CLIENT-LOG] Received response for EchoService.Echo

[RESULT] Response: reply: hello spark-rpc

=== Metrics ===
EchoService.Echo: calls=1
================
```

---

## 设计要点回顾

1. **洋葱模型**：Before 按注册顺序正向执行，After 按反向顺序执行
2. **可中断**：`OnBeforeCall` 返回 false 即终止链路，Handler 不会执行
3. **最小侵入**：Server 仅改动 `HandleRequest` 约 15 行；Client 仅改动 `CallMessage` 约 15 行
4. **线程安全由拦截器保证**：框架不加锁，拦截器实现者自行处理并发
5. **向后兼容**：不注册拦截器时行为完全不变，`interceptor_chain_.Empty()` 为 true 时跳过所有 hook 调用
