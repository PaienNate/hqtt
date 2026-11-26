package hqtt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// HTTPError is a non-2xx response received by a JSON helper. Use errors.As
// to distinguish it from a transport failure or an invalid response body.
type HTTPError struct {
	StatusCode int
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("hqtt: HTTP %d %s", e.StatusCode, http.StatusText(e.StatusCode))
}

// GetJSON fetches path under this client's service prefix. A nil out discards
// the response; an empty successful response leaves out unchanged.
func (c *Client) GetJSON(ctx context.Context, path string, out any) error {
	return c.doJSON(ctx, http.MethodGet, path, nil, out)
}

// PostJSON sends in as application/json (nil is JSON null), then decodes the
// response as in GetJSON. It does not retry a failed business request.
func (c *Client) PostJSON(ctx context.Context, path string, in, out any) error {
	data, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("hqtt: encode JSON request: %w", err)
	}
	return c.doJSON(ctx, http.MethodPost, path, bytes.NewReader(data), out)
}

func (c *Client) doJSON(ctx context.Context, method, path string, body io.Reader, out any) (err error) {
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.Contains(path, "#") {
		return fmt.Errorf("hqtt: expected /path?query without host or fragment, got %q", path)
	}
	// Construct the request with a fixed origin rather than resolving a URL
	// reference: selecting a different service requires a different prefix.
	req, err := http.NewRequestWithContext(ctx, method, "http://hqtt.local"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := resp.Body.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &HTTPError{StatusCode: resp.StatusCode}
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("hqtt: decode JSON response: %w", err)
	}
	return nil
}

// PublishEvent publishes on the event topic; it never waits for a business reply.
func (c *Client) PublishEvent(ctx context.Context, typ string, payload any) error {
	if !c.transport.isStarted() {
		return ErrClosed
	}
	return c.transport.PublishEvent(ctx, typ, payload)
}
