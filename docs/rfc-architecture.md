# RFC: Encore — AI API 代理架构设计

| 字段 | 值 |
|---|---|
| 项目 | Encore |
| 版本 | v0.3.8 |
| 日期 | 2026-05-06 |
| 状态 | Active |
| 作者 | jianzhoujz |
| 仓库 | github.com/jianzhoujz/encore |
| 许可证 | MIT |

---

## 1. 摘要

Encore 是一个轻量级本地反向代理，解决免费 AI API（NVIDIA NIM 等）速率限制导致应用中断的问题。它在应用和上游 API 之间插入一层透明代理，自动拦截可重试的错误（429/502/503/504、伪装为 200 的错误、伪装为 400 的限流），并在静默重试后向应用返回成功响应，使应用层完全感知不到限流的存在。

---

## 2. 动机与问题陈述

### 2.1 背景

NVIDIA NIM、IdeaLab 等平台提供免费的 AI 模型 API（DeepSeek、LLaMA、Mistral 等），但免费层附带严格的速率限制（如 ~40 RPM）。一旦请求过于密集，上游返回 `429 Too Many Requests`，导致：

- AI Agent（如 Claude Code）执行中断
- IDE 助手中途停止生成
- 自动化流水线崩溃

### 2.2 现有方案的不足

| 方案 | 问题 |
|---|---|
| 应用自行实现重试 | 每个客户端重复实现，逻辑不一致 |
| 降低请求频率 | 牺牲吞吐，治标不治本 |
| 使用 API 聚合服务 | 依赖第三方，增加延迟和隐私风险 |
| 直接重试 4xx/5xx | 无法处理伪装错误（见 2.3） |

### 2.3 上游 API 的非标准行为

Encore 需要处理三种非标准错误模式，这些是传统重试逻辑无法覆盖的：

**Masked Error（NVIDIA NIM）**
上游返回 HTTP 200，但 body 中包含错误信息（如 `rate limit exceeded`）。大多数重试逻辑只检查状态码，完全忽略此类错误。

**Disguised 400（IdeaLab）**
上游返回 HTTP 400，但 body 中嵌套了限流相关的错误信息（如 `requests are being throttled due to system capacity limits`），藏在多层 JSON 转义的 `detailMessage` 字段中。传统重试逻辑将 400 视为客户端错误不予重试。

**压缩错误响应**
部分上游（IdeaLab）使用 zstd 压缩错误响应体，不解压则无法检测错误内容。

---

## 3. 设计目标

1. **零侵入**：应用只需修改 API base URL，无需修改代码
2. **透明重试**：应用看到的始终是最终成功或彻底失败的响应，中间的重试过程完全透明
3. **协议兼容**：同时支持 OpenAI 和 Anthropic 两种 API 协议
4. **流式透传**：SSE 流式响应逐 chunk 传递，不引入缓冲延迟
5. **防重试风暴**：同一 provider 的请求串行化，防止并发重试加剧限流
6. **最小依赖**：单静态二进制，除 zstd 解压外无外部依赖
7. **开发体验**：重试/失败时通过终端通知提醒用户

---

## 4. 架构总览

```
┌──────────────────────────────────────────────────────────────────┐
│                         Encore 进程                              │
│                                                                  │
│  ┌─────────────┐                          ┌─────────────┐       │
│  │  OpenAI      │                          │  Anthropic   │       │
│  │  Server      │                          │  Server      │       │
│  │  :9090       │                          │  :9091       │       │
│  └──────┬───────┘                          └──────┬───────┘       │
│         │                                         │               │
│         └──────────────┬──────────────────────────┘               │
│                        │                                          │
│              ┌─────────▼──────────┐                               │
│              │   Request Handler  │                               │
│              │                    │                               │
│              │  1. Health Check   │                               │
│              │  2. Models Override│                               │
│              │  3. Proxy + Retry  │                               │
│              └─────────┬──────────┘                               │
│                        │                                          │
│              ┌─────────▼──────────┐                               │
│              │   Retry Engine     │                               │
│              │                    │                               │
│              │  upstreamMu.Lock() │                               │
│              │  for attempt...    │                               │
│              │    ├─ Send Request │                               │
│              │    ├─ Decode Body  │                               │
│              │    ├─ Error Detect │                               │
│              │    └─ Retry/Return │                               │
│              │  upstreamMu.Unlock()                              │
│              └─────────┬──────────┘                               │
│                        │                                          │
│         ┌──────────────┼──────────────┐                           │
│         │              │              │                           │
│  ┌──────▼──────┐ ┌─────▼──────┐ ┌────▼───────┐                  │
│  │ Status Code │ │  Masked    │ │  Disguised │                  │
│  │  Detector   │ │  200 Error │ │  400 Error │                  │
│  │ (429/5xx)   │ │  Detector  │ │  Detector  │                  │
│  └─────────────┘ └────────────┘ └────────────┘                  │
│                                                                  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐           │
│  │ Body Decoder │  │   Logger     │  │  Terminal    │           │
│  │ gzip/deflate │  │ console+file │  │ Notification │           │
│  │ zstd/identity│  │              │  │  OSC 9       │           │
│  └──────────────┘  └──────────────┘  └──────────────┘           │
│                                                                  │
│  ┌──────────────┐  ┌──────────────┐                              │
│  │   Config     │  │ Model List   │                              │
│  │  Manager     │  │  Override    │                              │
│  └──────────────┘  └──────────────┘                              │
└──────────────────────────────────────────────────────────────────┘
         │                                    │
         ▼                                    ▼
  ┌──────────────┐                    ┌──────────────┐
  │  Client App  │                    │  Upstream    │
  │  (Claude Code│                    │  AI API      │
  │   /curl/etc) │                    │  (NVIDIA NIM │
  └──────────────┘                    │   /IdeaLab)  │
                                      └──────────────┘
```

---

## 5. 模块详细设计

### 5.1 入口与命令行（cmd/encore/main.go）

CLI 入口，支持三个子命令：

| 命令 | 功能 |
|---|---|
| `encore start` | 加载配置 → 初始化日志 → 启动代理服务器（阻塞） |
| `encore version` | 输出版本号 |
| `encore help` | 输出使用说明 |

启动流程：

```
main() → runStart()
  ├─ config.Load()          // 加载并校验配置
  ├─ logger.New()           // 初始化双通道日志
  └─ proxy.StartServers()   // 启动协议服务器（阻塞）
```

版本号通过编译时 `var version = "0.3.8"` 注入，启动时打印版本和升级提示。

### 5.2 配置管理（internal/config/config.go）

#### 5.2.1 配置结构

```json
{
  "server": {
    "host": "127.0.0.1",
    "openaiPort": 9090,
    "anthropicPort": 9091
  },
  "log": {
    "consoleLevel": "info",
    "fileLevel": "debug"
  },
  "retry": {
    "maxRetries": 5,
    "retryInterval": 3000
  },
  "activeProviders": {
    "openai": "nvidia-nim",
    "anthropic": ""
  },
  "providers": {
    "nvidia-nim": {
      "name": "NVIDIA NIM",
      "protocol": "openai",
      "baseUrl": "https://integrate.api.nvidia.com/v1",
      "apiKey": "nvapi-xxx",
      "models": "nvidia-models.json",
      "overrideModel": "deepseek-v3"
    }
  }
}
```

#### 5.2.2 三阶段校验

配置加载采用三阶段校验，确保早期暴露问题：

**阶段一：JSON 结构校验（validateRawJSON）**
- 检查所有必填字段是否存在于原始 JSON 中
- 遍历 `providers` 下每个 provider 的必填字段
- 避免因 Go 零值（空字符串、0）静默填充而遗漏配置错误

**阶段二：反序列化（json.Unmarshal）**
- 将 JSON 解析为 Go 结构体

**阶段三：语义校验（validateConfig）**
- 端口范围（1-65535）、两端口不能相同
- 日志级别必须是 verbose/debug/info/error 之一
- maxRetries 和 retryInterval 必须为正数
- activeProviders 至少启用一个协议
- activeProviders 引用的 provider 必须存在且协议匹配
- 每个 provider 的 name/baseUrl/apiKey 不能为空，protocol 必须是 openai 或 anthropic

#### 5.2.3 协议与 Provider 映射

`ActiveProvider(protocol)` 方法根据协议名查找当前激活的 provider 配置。一个协议只能绑定一个 provider，但配置文件中可定义多个 provider 供切换。

### 5.3 代理服务器（internal/proxy/server.go）

这是项目的核心模块，包含代理转发、重试引擎、错误检测、响应处理等全部核心逻辑。

#### 5.3.1 Server 结构

```go
type Server struct {
    provider   config.ProviderConfig  // 绑定的上游 provider 配置
    config     *config.Config         // 全局配置
    logger     *logger.Logger         // 日志实例
    client     *http.Client           // HTTP 客户端（连接池复用）
    upstreamMu sync.Mutex             // 上游请求串行化锁
}
```

HTTP 客户端配置：
- 连接超时：30s
- KeepAlive：30s
- TLS 握手超时：10s
- 最大空闲连接：100
- 空闲连接超时：90s

#### 5.3.2 请求处理流程

```
handleRequest(w, r)
  ├─ HEAD / → 200 OK（健康检查）
  ├─ GET /v1/models → handleModels()（本地模型列表覆盖）
  └─ 其他 → proxyWithRetry(w, r)
       ├─ 读取并缓存请求体（用于重试回放）
       ├─ overrideModel()（可选：覆写 model 字段）
       ├─ buildUpstreamURL()（构建上游 URL）
       ├─ buildUpstreamHeaders()（构建上游请求头）
       ├─ upstreamMu.Lock()
       ├─ doWithRetry()（重试引擎）
       ├─ upstreamMu.Unlock()
       └─ pipeResponse()（响应回传）
```

#### 5.3.3 重试引擎（doWithRetry）

这是最核心的方法，决定了请求的完整生命周期：

```
doWithRetry(ctx, method, url, body, headers) → (*http.Response, error)

for attempt := 0; attempt <= maxRetries; attempt++ {
    if attempt > 0:
        sleep(retryInterval)

    req = newRequest(ctx, method, url, body)
    resp = client.Do(req)

    // 路径一：网络错误
    if err != nil:
        if attempt < maxRetries → notifyRetry(), continue
        else → notifyFailure(), return error

    // 路径二：SSE 流式响应 → 直接返回，不做 body 检测
    if isStreamingResponse(resp):
        return resp

    // 非流式：读取完整 body 并解码
    fullBody = readAll(resp.Body)
    resp.Body = nopCloser(bytes.NewReader(fullBody))  // 重置 body 供客户端读取
    decodedBody = decodeBody(headers, fullBody)

    // 路径三：标准可重试状态码 (429/502/503/504)
    if isRetryable(statusCode):
        if attempt < maxRetries → notifyRetry(), continue
        else → notifyFailure(), return resp  // 最后一次返回原始响应

    // 路径四：200 但 body 含错误（Masked Error）
    if statusCode == 200:
        if checkForMaskedError(resp, decodedBody):
            if attempt < maxRetries → notifyRetry(), continue
            else → notifyFailure(), return resp
        return resp  // 真正的 200 成功

    // 路径五：400 但 body 含限流信息（Disguised 400）
    if statusCode == 400:
        if checkFor400Error(resp, decodedBody):
            if attempt < maxRetries → notifyRetry(), continue
            else → notifyFailure(), return resp
        return resp  // 真正的客户端错误

    // 路径六：其他状态码 → 直接返回
    return resp
}
```

**设计要点：**

1. **请求体回放**：首次读取时缓存 bodyBytes，每次重试用 `bytes.NewReader(bodyBytes)` 创建新的 reader
2. **最后一次尝试**：无论响应是否可重试，都返回原始响应给客户端，确保不吞掉错误
3. **SSE 短路**：流式响应在收到 headers 后立即返回，不等待 body 完成，不做 body 检测
4. **body 双份处理**：原始编码的 body 保留在 `resp.Body` 供客户端消费，解码后的 body 仅用于日志和错误检测

#### 5.3.4 上游请求串行化

```go
s.upstreamMu.Lock()
resp, err := s.doWithRetry(ctx, method, url, bodyBytes, headers)
s.upstreamMu.Unlock()
```

`upstreamMu` 是 per-Server（即 per-provider）的互斥锁，保证同一 provider 任何时刻最多只有一个请求在飞（包括重试等待期间）。

**为什么需要串行化？**

上游速率限制通常是 per-minute 配额。如果并发客户端同时触发重试，N 个并发重试会瞬间消耗 N 倍配额，导致更多 429，形成重试风暴。串行化确保即使有多个客户端，重试也是逐个进行。

**锁的生命周期**：从进入 `doWithRetry` 到获得最终响应（或 SSE 流的 headers 到达）后立即释放。对于 SSE 流，锁在 headers 到达时释放，body 的流式传输不受锁阻塞。

#### 5.3.5 URL 构建（buildUpstreamURL）

```
OpenAI 协议：  去掉 /v1 前缀
  请求路径: /v1/chat/completions
  上游 URL: {baseUrl}/chat/completions
  （因为 baseUrl 已包含 /v1，如 https://integrate.api.nvidia.com/v1）

Anthropic 协议：保留原始路径
  请求路径: /v1/messages
  上游 URL: {baseUrl}/v1/messages
  （因为 baseUrl 不包含 /v1，如 https://api.anthropic.com）
```

#### 5.3.6 Header 构建（buildUpstreamHeaders）

移除的 Header（hop-by-hop + 客户端 auth）：
- `Connection`、`Keep-Alive`、`Transfer-Encoding`、`Upgrade`
- `Authorization`、`X-Api-Key`（移除客户端的，注入 provider 的）

注入的 Header（根据协议）：
- OpenAI：`Authorization: Bearer {apiKey}`
- Anthropic：`x-api-key: {apiKey}`

其他 Header 原样透传（包括 `Content-Type`、`Accept`、`Accept-Encoding` 等）。

#### 5.3.7 Model 覆写（overrideModel）

当 provider 配置了 `overrideModel` 时，解析请求体 JSON，将 `model` 字段替换为配置值。用于强制所有请求使用特定模型。

处理边界：
- `overrideModel` 为空 → 不覆写
- body 为空 → 不覆写
- body 不是合法 JSON → 不覆写
- JSON marshal/unmarshal 失败 → 不覆写

#### 5.3.8 响应回传（pipeResponse）

```
pipeResponse(w, resp):
  1. 复制所有上游响应 Header 到客户端
  2. 写入 StatusCode
  3. 判断 Content-Type：
     - text/event-stream → 逐块读取 + flush（4KB buffer）
     - 其他 → io.Copy 直接转发
```

SSE 流式响应的 flush 机制确保客户端（如 Claude Code）能实时收到生成的 token，不引入缓冲延迟。

### 5.4 错误检测

#### 5.4.1 标准状态码检测（isRetryable）

```go
429 Too Many Requests
502 Bad Gateway
503 Service Unavailable
504 Gateway Timeout
```

直接检查 HTTP 状态码，无需读取 body。

#### 5.4.2 Masked Error 检测（checkForMaskedError）

针对上游返回 HTTP 200 但 body 实际包含错误的情况。

**前置条件：**
- 非 SSE 响应（`Content-Type` 不含 `text/event-stream`）
- body 大小 ≤ 1024 字节（正常 AI 补全响应远大于此）

**检测策略一：JSON 结构检测**
```
1. 解析为 map[string]json.RawMessage
2. 如果有 "choices" 键 → 合法的补全响应，跳过
3. 如果有 "error" 键 → 检查 error.message 是否匹配可重试模式
4. error 可能是对象 {"message": "...", "code": "..."} 或纯字符串
```

**检测策略二：纯文本模式匹配**
```
body 长度 ≤ 512 字节，直接对文本做模式匹配
```

**可重试模式词表（retryableBodyPatterns）：**
```
rate limit exceeded
too many requests
requests are being throttled
throttled
throttling
upstream connect error
gateway timeout
internal server error
service unavailable
system capacity limits
server busy
模型提供方限流
限流
```

匹配方式：大小写不敏感的子串匹配。

#### 5.4.3 Disguised 400 检测（checkFor400Error）

针对上游返回 HTTP 400 但 body 实际包含限流错误的情况（IdeaLab）。

**前置条件：**
- 非 SSE 响应
- body 大小 ≤ 16KB

**检测策略一：递归 JSON 遍历（findRetryableMessage）**
```
最大递归深度：4 层
遍历所有字符串值，检查是否匹配可重试模式
如果字符串值看起来像 JSON（以 { 或 [ 开头），先解析再递归
```

递归遍历的必要性：IdeaLab 将上游错误嵌套在 `detailMessage` 字段中，该字段是转义的 JSON 字符串，内部又嵌套了转义的 JSON。实际错误信息可能藏在 3-4 层嵌套之下。

**检测策略二：纯文本模式匹配**
```
body 长度 ≤ 512 字节，直接做模式匹配
```

### 5.5 响应体解码（decodeBody）

由于代理透传了客户端的 `Accept-Encoding` Header，上游返回的响应可能是压缩的。Go 标准库的 `http.Transport` 仅在调用方未设置 `Accept-Encoding` 时自动解压 gzip，因此 Encore 必须自行解码。

| Content-Encoding | 解码方式 | 依赖 |
|---|---|---|
| `gzip` | `compress/gzip.NewReader` | Go 标准库 |
| `deflate` | `compress/flate.NewReader` | Go 标准库 |
| `zstd` | `klauspost/compress/zstd.NewReader` | 唯一外部依赖 |
| 其他/空 | 原样返回 | — |

解码失败时返回原始 body，不中断请求。

### 5.6 模型列表覆盖（internal/proxy/models.go）

当 provider 配置了 `modelsFile` 时，`GET /v1/models` 请求不转发到上游，而是返回本地 JSON 文件的内容。

```
handleModels(w, r):
  1. 检查 provider 是否配置了 modelsFile
  2. 检查路径是否为 /v1/models 且方法为 GET
  3. 读取 ~/.config/encore/{modelsFile}
  4. 校验 JSON 合法性
  5. 返回 200 + JSON 内容
```

用途：上游的模型列表可能包含不可用或不想要的模型，本地文件允许精确控制客户端可见的模型列表。

### 5.7 日志系统（internal/logger/logger.go）

双通道日志输出，独立控制级别：

| 通道 | 输出位置 | 格式 | 级别配置 |
|---|---|---|---|
| Console | stdout | 带颜色和时间戳 | `consoleLevel` |
| File | `~/Library/Logs/encore/encore.log` | 纯文本 + 时间戳 | `fileLevel` |

日志级别（由低到高）：`verbose` → `debug` → `info` → `error`

控制台颜色方案：
- VERBOSE：灰色
- DEBUG：青色
- INFO：绿色
- ERROR：红色

线程安全：通过 `sync.Mutex` 保护，防止并发写 interleaving。

### 5.8 终端通知

当请求重试或彻底失败时，Encore 通过 OSC 9 转义序列发送桌面通知：

```
\x1b]9;{message}\x07
```

**实现细节：**
- 直接写 `/dev/tty`（绕过 stdout 重定向）
- 消息长度限制 180 字符
- 控制字符清理：移除 BEL、ESC 等终端控制字符，防止注入攻击
- 不支持的终端静默忽略（`/dev/tty` 打开失败或终端不支持 OSC 9 均无副作用）

**通知场景：**
- 重试：`Encore retry {attempt}/{max} in {interval}: {reason}`
- 失败：`Encore failed after {max} retries: {reason}`

### 5.9 安全防护

#### 5.9.1 控制字符清理（sanitizeForLog）

所有写入日志的 body 内容经过清理，替换控制字符（BEL `\x07`、ESC `\x1b`、CR `\x0d`、NUL `\x00` 等）为 `.`，防止终端注入攻击。保留 `\t` 和 `\n` 用于可读性。

#### 5.9.2 通知消息清理（sanitizeNotificationMessage）

OSC 9 通知 payload 中的控制字符替换为空格，防止转义序列注入。

---

## 6. 依赖分析

### 6.1 外部依赖

| 依赖 | 版本 | 用途 | 选择原因 |
|---|---|---|---|
| `github.com/klauspost/compress` | v1.18.6 | zstd 解压 | Go 生态中最成熟的 zstd 实现；IdeaLab 使用 zstd 压缩错误响应 |

### 6.2 Go 标准库依赖

| 包 | 用途 | 使用位置 |
|---|---|---|
| `net/http` | HTTP Server + Client | server.go |
| `net` | 连接超时/KeepAlive 配置 | server.go |
| `compress/gzip` | gzip 响应体解码 | server.go |
| `compress/flate` | deflate 响应体解码 | server.go |
| `encoding/json` | JSON 解析与序列化 | server.go, config.go, models.go |
| `bytes` | 请求体缓存与回放 | server.go, server_test.go |
| `io` | 读写抽象、NopCloser | server.go |
| `strings` | 字符串操作、模式匹配 | server.go |
| `sync` | Mutex、WaitGroup | server.go, logger.go |
| `context` | 请求上下文与取消 | server.go |
| `os` | 文件读写、/dev/tty | main.go, server.go, config.go, logger.go, models.go |
| `fmt` | 格式化输出 | 全局 |
| `time` | 时间处理、sleep | server.go, logger.go |
| `path/filepath` | 路径拼接 | config.go, logger.go, models.go |
| `testing` | 单元测试 | server_test.go |

### 6.3 零依赖选择

项目刻意最小化外部依赖，除 zstd 外全部使用标准库。好处：

- 编译产物为单静态二进制，无动态链接
- 无供应链攻击面
- 无版本冲突
- Homebrew 分发简单

---

## 7. 部署架构

### 7.1 运行模式

Encore 作为本地进程运行，监听 127.0.0.1 上的两个端口：

```
┌─────────────────────────────────────────────────┐
│                   本地机器                       │
│                                                  │
│  ┌──────────┐    ┌──────────────────────────┐   │
│  │Claude Code│───▶│ Encore :9091 (Anthropic) │───┼──▶ NVIDIA NIM
│  └──────────┘    │                          │   │    (or any API)
│                  │ Encore :9090 (OpenAI)    │───┼──▶ IdeaLab
│  ┌──────────┐    │                          │   │    (or any API)
│  │  curl     │───▶│                          │   │
│  └──────────┘    └──────────────────────────┘   │
│                                                  │
└─────────────────────────────────────────────────┘
```

### 7.2 安装方式

```bash
# Homebrew（推荐）
brew tap jianzhoujz/tap
brew install encore

# 源码编译
go build -o encore ./cmd/encore
```

### 7.3 配置文件

位置：`~/.config/encore/config.json`

可选模型列表文件：`~/.config/encore/{modelsFile}`

日志文件：`~/Library/Logs/encore/encore.log`

---

## 8. 关键设计决策

### 8.1 为什么用双端口而非单端口路径分发？

| 方案 | 优点 | 缺点 |
|---|---|---|
| 双端口 | 协议完全隔离，无需猜测路径属于哪个协议 | 占用两个端口 |
| 单端口 + 路径 | 只占一个端口 | OpenAI 和 Anthropic 路径有重叠（如都有 /v1/messages），无法可靠区分 |

选择双端口：可靠性优先，两个端口的成本可忽略。

### 8.2 为什么串行化而非并发重试？

| 方案 | 优点 | 缺点 |
|---|---|---|
| 串行化 | 避免重试风暴，保护上游配额 | 增加尾延迟 |
| 并发重试 | 更快完成重试 | 多个并发重试消耗更多配额，可能加剧限流 |

选择串行化：免费层的配额极其有限（~40 RPM），并发重试的风险远大于收益。

### 8.3 为什么 SSE 流不做 body 检测？

1. SSE body 是无限流，无法完整读取后再检测
2. SSE 响应中通常不会出现 masked error（上游返回 SSE 时会正确使用 4xx/5xx 状态码）
3. 压缩的 SSE body 可能包含 BEL/ESC 字节，输出到日志会触发终端响铃

### 8.4 为什么 masked error 只检查 ≤1024 字节的 body？

正常 AI 补全响应通常远大于 1KB。将检测范围限制在小 body 内：
- 避免对大响应做无意义的模式匹配，节省 CPU
- 避免误报：大 body 中偶然包含 "server busy" 等词的可能性随 body 增大而上升

---

## 9. 测试策略

当前测试覆盖在 `internal/proxy/server_test.go` 中，聚焦核心错误检测和解码逻辑：

| 测试 | 验证内容 |
|---|---|
| `TestCheckFor400ErrorDetectsNestedDetailMessageThrottle` | 深层嵌套 JSON 中的限流信息能被检测到 |
| `TestCheckFor400ErrorLeavesValidationErrorNonRetryable` | 真正的客户端错误（如 invalid model）不会被误判为可重试 |
| `TestDecodeBodyGzip` | gzip 解码正确性 |
| `TestDecodeBodyZstd` | zstd 解码正确性 |
| `TestDecodeBodyIdentityPassthrough` | 无编码时原样返回 |
| `TestDecodeBodyUnknownEncodingFallsBack` | 不支持的编码（如 brotli）回退返回原始 body |
| `TestTruncateBodyScrubsControlCharacters` | 日志输出中控制字符被清理 |
| `TestOSC9NotificationSequenceSanitizesControlCharacters` | 通知序列中控制字符被清理 |
| `TestRetryableStatusReasonIncludesStatusAndBody` | 重试原因包含状态码和 body 预览 |

---

## 10. 已知限制与未来方向

### 10.1 已知限制

1. **单 provider per 协议**：每个协议同时只能激活一个 provider，无法负载均衡或故障转移
2. **固定重试间隔**：不支持指数退避，所有重试使用相同的 `retryInterval`
3. **无请求队列**：串行化期间后续请求被阻塞，没有排队机制
4. **仅 macOS**：日志路径硬编码 `~/Library/Logs/`，终端通知依赖 `/dev/tty`
5. **无配置热加载**：修改配置需要重启
6. **Anthropic 协议为透传模式**：未实现 Anthropic 特有的错误检测逻辑

### 10.2 可能的改进方向

1. **指数退避**：重试间隔递增，避免固定间隔在高峰期效果不佳
2. **多 provider 负载均衡**：同一协议支持多个 provider，429 时自动切换
3. **请求队列与背压**：超过并发限制时排队而非阻塞
4. **跨平台支持**：日志路径和终端通知适配 Linux/Windows
5. **配置热加载**：监听配置文件变化，无需重启
6. **指标导出**：Prometheus 格式的重试/延迟/错误率指标
7. **Anthropic 错误检测**：针对 Anthropic API 的特有错误模式添加检测

---

## 附录 A：完整数据流时序图

```
Client                  Encore                    Upstream API
  │                       │                            │
  │── POST /v1/chat ────▶│                            │
  │                       │── read body, cache ───────▶│
  │                       │── overrideModel() ────────▶│
  │                       │── buildUpstreamURL() ─────▶│
  │                       │── buildUpstreamHeaders() ─▶│
  │                       │                            │
  │                       │── upstreamMu.Lock() ──────▶│
  │                       │                            │
  │                       │── POST /chat/completions ─▶│
  │                       │◀── 429 Too Many Requests ──│
  │                       │── sleep(retryInterval) ───▶│
  │                       │── POST /chat/completions ─▶│
  │                       │◀── 200 OK (masked error) ──│
  │                       │── checkForMaskedError() ──▶│
  │                       │── sleep(retryInterval) ───▶│
  │                       │── POST /chat/completions ─▶│
  │                       │◀── 200 OK (real response) ─│
  │                       │                            │
  │                       │── upstreamMu.Unlock() ────▶│
  │                       │── pipeResponse() ─────────▶│
  │◀── 200 OK ───────────│                            │
  │                       │                            │
```

## 附录 B：错误检测决策树

```
Response
  │
  ├─ Network Error → Retry
  │
  ├─ SSE (text/event-stream) → Return immediately
  │
  ├─ Status 429/502/503/504 → Retry
  │
  ├─ Status 200
  │   ├─ body > 1024B → Return (assume success)
  │   ├─ JSON with "choices" → Return (legitimate completion)
  │   ├─ JSON with "error" + retryable pattern → Retry
  │   ├─ Short text + retryable pattern → Retry
  │   └─ No match → Return
  │
  ├─ Status 400
  │   ├─ body > 16KB → Return (pass through)
  │   ├─ JSON with nested retryable pattern → Retry
  │   ├─ Short text + retryable pattern → Retry
  │   └─ No match → Return (pass through)
  │
  └─ Other status → Return (pass through)
```

## 附录 C：项目文件结构

```
encore/
├── cmd/
│   └── encore/
│       └── main.go              # CLI 入口，命令分发
├── internal/
│   ├── config/
│   │   └── config.go            # 配置结构定义、加载、三阶段校验
│   ├── logger/
│   │   └── logger.go            # 双通道日志（控制台 + 文件）
│   └── proxy/
│       ├── server.go            # 代理核心：转发、重试引擎、错误检测、响应处理
│       ├── server_test.go       # 核心逻辑单元测试
│       └── models.go            # 自定义模型列表覆盖
├── go.mod                       # Go 模块定义
├── go.sum                       # 依赖校验
├── README.md                    # 英文文档
├── README_CN.md                 # 中文文档
└── LICENSE                      # MIT 许可证
```
