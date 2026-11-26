package hqtt_test

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/PaienNate/hqtt"
)

// TestGinEngine proves that a *gin.Engine needs no changes to run behind the
// bridge: routing, path params, body binding, NoRoute and response helpers all
// work, and the two paths that cannot work (streaming, hijacking) fail politely
// instead of panicking.
//
// The panic risk is real: gin 1.9 and earlier assert http.Flusher,
// http.Hijacker and http.CloseNotifier without an ok check, so a handler that
// calls c.Stream against a bare http.ResponseWriter takes the process down.
func TestGinEngine(t *testing.T) {
	gin.SetMode(gin.TestMode)

	engine := gin.New()
	engine.Use(gin.Recovery())
	if err := engine.SetTrustedProxies(nil); err != nil {
		t.Fatalf("SetTrustedProxies: %v", err)
	}

	engine.GET("/api/v1/ping", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"pong":      true,
			"requestID": hqtt.RequestID(c.Request.Context()),
			"clientIP":  c.ClientIP(),
			"path":      c.Request.URL.Path,
			"query":     c.Query("q"),
		})
	})
	engine.POST("/api/v1/notify", func(c *gin.Context) {
		var payload struct {
			Msg string `json:"msg"`
		}
		if err := c.ShouldBindJSON(&payload); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{"echo": payload.Msg})
	})
	engine.GET("/api/v1/items/:id", func(c *gin.Context) {
		c.String(http.StatusOK, "id="+c.Param("id"))
	})
	engine.GET("/api/v1/stream", func(c *gin.Context) {
		chunks := []string{"chunk-1;", "chunk-2;", "chunk-3;"}
		i := 0
		c.Stream(func(w io.Writer) bool {
			if i >= len(chunks) {
				return false
			}
			_, _ = io.WriteString(w, chunks[i])
			i++
			return true
		})
	})
	engine.GET("/api/v1/hijack", func(c *gin.Context) {
		_, _, err := c.Writer.Hijack()
		c.JSON(http.StatusOK, gin.H{"hijack": err.Error()})
	})
	engine.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, gin.H{"code": "not_found", "path": c.Request.URL.Path})
	})

	bridge := newTestBridge(t, engine, nil)

	t.Run("json response", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/api/v1/ping?q=hello", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d body = %s", resp.StatusCode, body)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("content-type = %q", ct)
		}
		var got struct {
			Pong      bool   `json:"pong"`
			RequestID string `json:"requestID"`
			ClientIP  string `json:"clientIP"`
			Path      string `json:"path"`
			Query     string `json:"query"`
		}
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("decode: %v (%s)", err, body)
		}
		if !got.Pong || got.Query != "hello" || got.Path != "/api/v1/ping" {
			t.Fatalf("payload = %+v", got)
		}
		if got.RequestID == "" {
			t.Error("gin saw no request ID in the request context")
		}
		// A synthetic but parseable RemoteAddr is what keeps ClientIP working.
		if got.ClientIP != "10.0.0.1" {
			t.Errorf("ClientIP = %q, want 10.0.0.1", got.ClientIP)
		}
	})

	t.Run("body binding", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodPost, "/api/v1/notify", []byte(`{"msg":"hi"}`),
			map[string]string{"Content-Type": "application/json"})
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("status = %d body = %s", resp.StatusCode, body)
		}
		if !strings.Contains(string(body), `"echo":"hi"`) {
			t.Fatalf("body = %s", body)
		}
	})

	t.Run("path parameters", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/api/v1/items/42", nil, nil)
		if resp.StatusCode != http.StatusOK || string(body) != "id=42" {
			t.Fatalf("status = %d body = %q", resp.StatusCode, body)
		}
	})

	t.Run("streaming is buffered, not fatal", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/api/v1/stream", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		if string(body) != "chunk-1;chunk-2;chunk-3;" {
			t.Fatalf("body = %q", body)
		}
	})

	t.Run("hijack fails politely", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/api/v1/hijack", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		if !strings.Contains(string(body), "not supported") {
			t.Fatalf("body = %s, want a not-supported error", body)
		}
	})

	t.Run("NoRoute", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/api/v1/missing", nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		if !strings.Contains(string(body), "not_found") {
			t.Fatalf("body = %s", body)
		}
	})
}
