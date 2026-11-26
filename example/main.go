// Command example is the smallest complete hqtt setup: two MQTT
// connections, one server, one client, and the client reading the server's data.
//
//	go run ./example
//
// It talks to a real broker, so the broker must be reachable. Credentials are
// never stored in this file: set them in the environment first.
//
//	export HQTT_USER=...  HQTT_PASS=...
//	export HQTT_BROKER=tcp://host:1883   # optional, overrides the default
//
// Subscribe to {prefix}/# from another MQTT client to watch the traffic.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gin-gonic/gin"

	"github.com/PaienNate/hqtt"
	"github.com/PaienNate/hqtt/paho"
)

const (
	// 默认的内网 broker；用 HQTT_BROKER 覆盖。
	defaultBroker = "tcp://172.24.7.66:30006"
	// 两端共享的话题根。同一 broker 上换 prefix 就是换一台设备。
	prefix = "v0/test"
)

// 账号密码不写进仓库，从环境变量读。
var (
	username = os.Getenv("HQTT_USER")
	password = os.Getenv("HQTT_PASS")
)

func brokerURL() string {
	if v := os.Getenv("HQTT_BROKER"); v != "" {
		return v
	}
	return defaultBroker
}

func main() {
	if username == "" || password == "" {
		log.Fatal("请先设置环境变量 HQTT_USER 和 HQTT_PASS（账号密码不写进仓库）")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// ============================================================
	// 1. 先初始化两个 MQTT Paho 连接：一个给服务端，一个给客户端
	// ============================================================
	// 连接、重连、会话都由宿主负责，库只拿走后的 client。
	serverConn := connect("mb-example-server")
	defer serverConn.Disconnect(200)

	clientConn := connect("mb-example-client")
	defer clientConn.Disconnect(200)

	// ============================================================
	// 2. 服务端代码
	// ============================================================
	// 一个普通的 gin 引擎，handler 一行都不用改；注意它没有 ListenAndServe。
	// 谁在 {prefix}/req/# 上 publish，谁就能调用这些 handler。
	gin.SetMode(gin.ReleaseMode) // 示例而已，去掉路由横幅
	engine := gin.New()
	engine.Use(gin.Recovery())

	engine.GET("/api/v1/status", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"device": "device-42",
			"online": true,
			"temp":   23.5,
			// 请求 ID 在两侧日志里能对上
			"requestID": hqtt.RequestID(c.Request.Context()),
		})
	})

	engine.POST("/api/v1/command", func(c *gin.Context) {
		var in struct {
			Action string `json:"action" binding:"required"`
		}
		if err := c.ShouldBindJSON(&in); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"accepted": true, "action": in.Action})
	})

	// Serve 订阅完成后才返回；它不阻塞，也不开端口。Close 只退订。
	server, err := hqtt.Serve(ctx, paho.Wrap(serverConn), prefix, engine)
	if err != nil {
		log.Fatalf("serve: %v", err)
	}
	defer server.Close()

	// ============================================================
	// 3. 客户端代码
	// ============================================================
	// 指向同一个 prefix 即可，可并发复用；不要每个请求都新建一个。
	device, err := hqtt.OpenClient(ctx, paho.Wrap(clientConn), prefix)
	if err != nil {
		log.Fatalf("open client: %v", err)
	}
	defer device.Close()

	// ============================================================
	// 4. 演示：客户端把服务端的数据取回来
	// ============================================================
	var status struct {
		Device    string  `json:"device"`
		Online    bool    `json:"online"`
		Temp      float64 `json:"temp"`
		RequestID string  `json:"requestID"`
	}
	if err := device.GetJSON(ctx, "/api/v1/status", &status); err != nil {
		log.Fatalf("GET /api/v1/status: %v", err)
	}
	fmt.Printf("GET  /api/v1/status  → device=%s online=%v temp=%.1f (requestID=%s)\n",
		status.Device, status.Online, status.Temp, status.RequestID)

	var reply struct {
		Accepted bool   `json:"accepted"`
		Action   string `json:"action"`
	}
	if err := device.PostJSON(ctx, "/api/v1/command", map[string]any{"action": "reboot"}, &reply); err != nil {
		log.Fatalf("POST /api/v1/command: %v", err)
	}
	fmt.Printf("POST /api/v1/command → accepted=%v action=%s\n", reply.Accepted, reply.Action)

	// 服务端拒绝也是正常的 HTTP 响应（这里是 ShouldBindJSON 的 400）。
	err = device.PostJSON(ctx, "/api/v1/command", map[string]any{}, nil)
	var httpErr *hqtt.HTTPError
	if errors.As(err, &httpErr) {
		fmt.Printf("POST /api/v1/command → 被拒绝：HTTP %d\n", httpErr.StatusCode)
	}

	fmt.Println("这条请求从头到尾只走了 MQTT，服务端没有监听任何 HTTP 端口。")
}

// connect 建立一个 paho 连接。
//
// 示例用 clean session，避免反复运行时在 broker 上留下会话。生产环境应当用
// 固定 clientID + SetCleanSession(false) + SetResumeSubs(true)，断线期间的
// QoS 1 消息才会排队并补送（前提是 broker 的会话过期时间足够长）。
func connect(clientID string) pahomqtt.Client {
	opts := pahomqtt.NewClientOptions().
		AddBroker(brokerURL()).
		SetClientID(clientID).
		SetUsername(username).
		SetPassword(password).
		SetCleanSession(true).
		SetAutoReconnect(true).
		SetConnectRetry(false).
		SetConnectTimeout(10 * time.Second).
		SetKeepAlive(30 * time.Second)

	conn := pahomqtt.NewClient(opts)
	token := conn.Connect()
	if !token.WaitTimeout(15 * time.Second) {
		log.Fatalf("%s: 连接超时（%s 可达吗？）", clientID, brokerURL())
	}
	if err := token.Error(); err != nil {
		log.Fatalf("%s: %v", clientID, err)
	}
	return conn
}
