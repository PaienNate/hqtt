# hqtt

把 HTTP 请求/响应装进 MQTT，让**没有公网地址**的服务端也能被网关"主动调用"。

两端各连一个 broker：网关把请求 publish 到主题，服务端把响应 publish 回来。服务端代码是普通的 `http.Handler`（Gin、Echo、`http.ServeMux` 都行），网关代码是普通的 `http.Client`——两边都不需要改写业务逻辑。

独立模块，不依赖本仓库的 `redisui`。运行时依赖只有两个：`github.com/eclipse/paho.mqtt.golang`（唯一的 broker 集成）和 `github.com/klauspost/compress`（zstd）。`gin` 只被 `example/` 使用，库代码不 import 它。

```bash
go get github.com/PaienNate/hqtt
```

---

## 1. 快速开始

### 服务端（NAT 内，不监听任何端口）

```go
engine := gin.New()
engine.Use(gin.Recovery())
engine.POST("/api/v1/notify", notifyHandler) // 原有 handler，一行不改

srv, err := hqtt.Serve(ctx, broker, "factory/device-42", engine)
if err != nil {
	return err
}
defer srv.Close() // 只退订，不断开 broker 连接

srv.OnEvent("alarm", func(ev hqtt.Event) {
	var payload Alarm
	if err := ev.Bind(&payload); err == nil {
		handleAlarm(payload)
	}
})
```

`Serve` 在订阅完成之后才返回，返回即可用；它不阻塞，也不会启动任何 HTTP 监听。

### 网关端（一个前缀一个客户端，可并发复用）

```go
device, err := hqtt.OpenClient(ctx, broker, "factory/device-42")
if err != nil {
	return err
}
defer device.Close()

if err := device.GetJSON(ctx, "/api/v1/status", &status); err != nil {
	return err
}
if err := device.PostJSON(ctx, "/api/v1/notify", notice, &reply); err != nil {
	return err
}
return device.PublishEvent(ctx, "alarm", alarm) // 单向，不等业务回包
```

已有函数如果收的是 `*http.Client`，直接传 `device.HTTP()`，不用改写。

### broker 从哪来

连接、重连、会话都由宿主负责，库只做两个方法的转换：

```go
opts := pahomqtt.NewClientOptions().
	AddBroker("tcp://broker:1883").
	SetClientID("device-42").
	SetUsername("user").SetPassword("pass").
	SetCleanSession(false).   // 保留会话，离线队列才有意义
	SetResumeSubs(true).      // 重连后自动恢复订阅
	SetAutoReconnect(true)

conn := pahomqtt.NewClient(opts)
if tok := conn.Connect(); !tok.WaitTimeout(10*time.Second) || tok.Error() != nil {
	return tok.Error()
}
defer conn.Disconnect(250)

broker := paho.Wrap(conn) // github.com/PaienNate/hqtt/paho
```

---

## 2. 架构

```mermaid
flowchart LR
  subgraph GW["网关侧"]
    HC["http.Client"] --> RT["Transport<br/>http.RoundTripper"]
  end
  subgraph BR["MQTT Broker"]
    T1["{prefix}/req/#"]
    T2["{prefix}/resp/{inbox}/#"]
    T3["{prefix}/event/#"]
  end
  subgraph SV["服务端（NAT 内）"]
    SRV["Server"] --> H["http.Handler<br/>gin / ServeMux"]
  end
  RT -->|"publish req/{METHOD}/{path}"| T1
  T1 -->|"启动时订阅一次"| SRV
  SRV -->|"publish resp/{inbox}/{id}"| T2
  T2 -->|"启动时订阅一次"| RT
  RT -->|"publish event/{type}"| T3
  T3 -->|"启动时订阅一次"| SRV
```

一次请求 = 两条 MQTT 消息（请求 + 响应）。QoS 1 下每条各有一次 PUBACK，即一次调用最多 4 次协议往返。

两端各只订阅一次：服务端订 `req/#` 与 `event/#`，网关订自己的 `resp/{inbox}/#`，回包在本地按请求 ID 派发。**没有** per-call 的 SUBSCRIBE/UNSUBSCRIBE。

---

## 3. 主题与信封

| 用途 | 主题 | 方向 |
|---|---|---|
| 请求 | `{prefix}/req/{METHOD}/{escaped-path}` | 网关 → 服务端 |
| 响应 | `{prefix}/resp/{inbox}/{reqID}` | 服务端 → 网关 |
| 事件 | `{prefix}/event/{type}` | 任意方向，不等回包 |

- `prefix` 标识**服务**，`inbox` 标识**调用方**。同一个 broker 上换 `prefix` 就是换设备，URL 里的主机名不参与路由。
- 路径用 `url.PathEscape` 压成**单个** topic 层级，`+` 额外转义（它是通配符）。例如 `/api/v1/echo` → `%2Fapi%2Fv1%2Fecho`。
- 主题里的 method/path 只是给 broker 侧路由与计费用的元数据；信封里的字段才是权威。

### payload 帧格式

每个 payload 是 **4 字节帧头 + 内容**：

| 帧头 | 内容 |
|---|---|
| `HQJ1` | 未压缩的 JSON 信封（信封小于 512 B 时走这条） |
| `HQZ1` | zstd 压缩后的 JSON 信封（≥ 512 B 时） |

帧头的用处：接收端先判帧再解码；两端配置不一致时报 `ErrCodecMismatch`（"the peer is probably compressing"），而不是一句看不懂的 JSON 解析错误。

抓包示例（去掉前 4 字节即可读）：

```
HQJ1{"id":"bb805ba9…","status":200,"headers":{"Content-Type":["application/json; charset=utf-8"]},"body":"eyJvayI6dHJ1ZSwicmVxdWVzdElEIjoiYmI4MDViYTkxNGQ4YTRiNGNhMzIwYzE1OGIwNWQ5NDYifQ=="}
     └ id 是请求 ID；body 是 base64 的响应体 → {"ok":true,"requestID":"bb805ba9…"}
```

### 信封字段

请求（`hqtt.Request`）：

| 字段 | 说明 |
|---|---|
| `id` | 请求 ID；响应原样带回，服务端用它做去重 |
| `inbox` | 回应信箱，响应发到 `resp/{inbox}/{id}` |
| `method` `path` `raw_path` `query` | 重建 `*http.Request` 所需；`query` 存原始串，保留顺序与重复键 |
| `scheme` `host` `remote_addr` | 半合成字段，让 `c.ClientIP()`、绝对 URL 生成不塌 |
| `deadline_unix_ms` | 调用方放弃的时刻；服务端据此丢弃陈旧请求 |
| `headers` | `map[string][]string`（**不是** `map[string]string`，否则 `Set-Cookie` 会被压成逗号串） |
| `body` | `[]byte` → JSON base64，可承载任意二进制 |

响应（`hqtt.Response`）：`id`、`status`、`headers`、`body`，外加 `error`（服务端拒绝原因，例如 deadline 已过）。

---

## 4. 投递语义（请按字面理解）

**QoS 固定为 1**，请求、响应、事件共六处收发（3 个发布 + 3 个订阅）全部使用 `AtLeastOnce`，没有配置开关。`paho` 适配器还会校验 broker 实际授予的 QoS，低于请求值直接报错。

能保证：

- 一次请求在**同一个服务端进程**内只执行一次：处理中的重复投递被合并，完成后的重复投递在 `IdempotencyTTL`（默认 60s）内返回缓存结果。
- 不同客户端、不同请求之间的回包不会串（按 `inbox` + `reqID` 归属）。
- 客户端取消或超时不影响其他调用。

**不能保证**：

- **恰好一次**。QoS 1 是至少一次，语义上是"可能重复"。
- **跨进程重启的去重**。服务端重启后去重记录丢失，同一 `reqID` 再投会再执行一次。
- **跨副本去重**。两个服务端副本都订 `{prefix}/req/#` 时，每个副本都会执行一次。
- **超时 = 没执行**。调用方超时只说明没收到回包，业务可能已经执行完。库**不会**用新 ID 自动重发 POST。

去重的实际含义：`hqtt` 保护"同一请求 ID 的重复投递"，不保护"业务上的重复调用"。

---

## 5. 明确不支持

| 不支持 | 原因 / 表现 |
|---|---|
| 流式 body（chunked） | MQTT 整包投递。`Flush()` 是 no-op，整个响应最后一次性发回 |
| SSE / WebSocket / 长轮询 | 需要长连接。WebSocket upgrade 会拿到 `http.ErrNotSupported` |
| HTTP 层 gzip（`Content-Encoding`） | 自定义 `RoundTripper` 既不自动协商也不自动解压；压缩只在信封层。两端都会剥掉 `Accept-Encoding` |
| body 超过 `MaxBody`（默认 1 MiB） | 全量缓冲换简单性；大文件请传引用 |
| 单条消息超过 broker 包上限 | broker 会直接拒绝；`message_size_limit` / `max_packet_size` 要一起调 |
| 基于 IP 的鉴权/限流 | 所有请求都来自 broker，`RemoteAddr` 是半合成的 |

能用的（都有测试）：重定向（`Location` 走相对路径，`http.Client` 会自动再发一次）、Cookie、multipart、`NoRoute`/404/304/204、二进制 body、重复 `Set-Header`。

---

## 6. 并发与容量

| 场景 | 结论 |
|---|---|
| 一个服务端 + N 个客户端 | 默认形态，也是最强保证。每个客户端用**独立 inbox**（`OpenClient` 默认随机生成） |
| 两个客户端误用同一 inbox | 仍然正确（每条回包双方都收到，非属主按 `reqID` 查不到就丢弃），只是浪费带宽 |
| 服务端多副本 | **必须**用共享订阅 `$share/{group}/{prefix}/req/#`，否则每个副本都执行一次 |

容量由两个配置决定：

- `ServerConfig.MaxBody`：单个 body 上限，也是内存边界的因子。
- `ServerConfig.MaxConcurrent`：同时在跑的 handler 数（0 = 不限）。超时后排队者会收到 504。
- 没有 per-client 配额：一个客户端刷满并发会让其他客户端排队。需要隔离就按客户端拆 prefix。

---

## 7. 错误处理

| 值 | 何时出现 |
|---|---|
| `ErrTimeout` | 预算内没收到回包（`errors.Is` 可判别） |
| `ErrBodyTooLarge` | 请求体超过 `MaxBody`，未发出 |
| `ErrNotStarted` | `Transport` 还没 `Start` 就发请求 |
| `ErrClosed` | 已 `Close` 之后再调用 |
| `ErrCodecMismatch` | 两端 codec 不一致（帧头对不上） |
| `*HTTPError` | `GetJSON`/`PostJSON` 收到非 2xx，`errors.As` 后读 `StatusCode` |
| `ResponseError(resp)` | 普通 `http.Client` 拿到服务端拒绝原因（`X-Hqtt-Error`） |

服务端的拒绝（deadline 已过、body 过大、handler panic）都是**正常的 HTTP 响应**，带状态码（504 / 413 / 500）；只有"根本没有响应"才是 Go error。这样调用方仍然可以按状态码分支。

handler panic 会转成 500 并带 `{"error":"handler panic"}`；`panic(http.ErrAbortHandler)` 则按 net/http 语义**不发送任何响应**，调用方等到超时。

---

## 8. 低层 API

便捷入口覆盖常规用法。需要下面这些时，用低层构造：

```go
srv, err := hqtt.NewServer(broker, hqtt.ServerConfig{
	Prefix:  "factory/device-42",
	Handler: engine,
	Codec:   hqtt.JSONCodec{},        // 自定义 codec（例如抓包可读）
	MaxBody: 512 << 10,
	MaxConcurrent: 32,
	IdempotencyTTL: 2 * time.Minute,
	OnError: func(err error) { log.Printf("bridge: %v", err) },
})
if err != nil { return err }
if err := srv.OnEvent("alarm", handler); err != nil { return err } // 订阅前注册
if err := srv.Start(ctx); err != nil { return err }
defer srv.Close()

tr, err := hqtt.NewTransport(broker, hqtt.TransportConfig{
	Prefix:  "factory/device-42",
	Inbox:   "gw-1",                 // 稳定 inbox（重启后仍收得到补送的响应）
	Codec:   hqtt.JSONCodec{},
	Timeout: 10 * time.Second,
	OnError: func(err error) { log.Printf("bridge: %v", err) },
})
if err != nil { return err }
if err := tr.Start(ctx); err != nil { return err }
defer tr.Close()

client := &http.Client{Transport: tr}
```

`Codec` 是一个接口（`Encode(v any) ([]byte, error)` / `Decode(data []byte, v any) error`），换成自己的实现即可叠加加密，不需要改 `Server`/`Transport`。

---

## 9. 测试与示例

```bash
go test ./...            # 单元 + 集成（进程内 broker，无外部依赖）
go test -race ./...      # 并发/竞态
```

`internal/testbroker` 是一个进程内 broker（真实 `+`/`#` 通配语义、可模拟重复投递与延迟），库自己的测试用它，不需要 Docker。

可运行的示例（`example/`，无 flag，直接 `go run`）：

```bash
go run ./example
```

它按四段组织：先建两个 paho 连接，再是服务端（Gin，不监听端口），再是客户端（`OpenClient` + `GetJSON`/`PostJSON`），最后演示客户端把服务端的数据取回来——包含一次 `ShouldBindJSON` 的 400 拒绝。默认连 `tcp://172.24.7.66:30006`（`v0/test` 前缀），改文件顶部的常量即可指向别的 broker；订阅 `{prefix}/#` 就能看到线上数据。

### 目录结构

```
hqtt/                     模块根（go.mod）
├── *.go                        核心：信封、主题、codec、Server、Transport、writer、幂等
├── mqttclient/                 叶子接口（Publisher / Subscriber / QoS）
├── paho/                       唯一的 broker 适配器
├── internal/testbroker/        进程内 broker（测试与示例用，不对外）
└── example/                    最小可运行示范：两个 paho 连接 + Gin + 客户端取数
```

---

## 10. 已知边界与取舍

- **加密未实现**：只有 zstd 压缩。要做 AEAD，实现一个 `Codec` 即可；注意先压缩后加密、AAD 绑定 `reqID` 与 topic、双向用 HKDF 派生两把子密钥。
- **鉴权归 broker**：库不做鉴权。能往 `{prefix}/req/#` 发布的人就能调用全部 handler。本项目按自用/内网场景设计，不加固 `inbox` 冒充问题（`inbox` 由客户端自报）。
- **`MaxBody` 不是响应侧的硬上限**：writer 会先缓冲再检查，超限后返回 413/500 而不是截断的成功响应。
- **小包固定开销**：每次往返约 300–500 B（信封 JSON + base64 膨胀），1 KiB 以下的 body 在线上比裸 body 更贵；压缩阈值默认 512 B 就是为了别把小微包压胖。
- **`klauspost/compress` 钉 v1.17.11**：v1.18+ 的 `go.mod` 要求 Go 1.24，会抬高本模块下限。
- **`gin` 仅用于 `example/`**：库代码不 import，但会出现在模块依赖图里。
- **重连与离线队列归 broker 与会话配置**：`session_expiry_interval`、`max_mqueue_len`、节点重启（内存会话）都会影响"离线补送"能否成立。
