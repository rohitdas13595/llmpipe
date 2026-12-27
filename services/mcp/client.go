// Package mcp connects to Model Context Protocol servers and registers their
// tools into an llmpipe tools.Registry so chat / realtime models can call them.
package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/rohitdas13595/llmpipe/processors/tools"
)

// Client wraps an MCP ClientSession and can register remote tools locally.
type Client struct {
	session *mcp.ClientSession
	prefix  string // optional name prefix to avoid collisions
}

// ConnectStdio starts command and connects over stdio (MCP CommandTransport).
func ConnectStdio(ctx context.Context, command string, args ...string) (*Client, error) {
	cmd := exec.CommandContext(ctx, command, args...)
	return connect(ctx, &mcp.CommandTransport{Command: cmd})
}

// ConnectHTTP connects to a streamable-HTTP MCP server at endpoint.
func ConnectHTTP(ctx context.Context, endpoint string, httpClient *http.Client) (*Client, error) {
	t := &mcp.StreamableClientTransport{Endpoint: endpoint}
	if httpClient != nil {
		t.HTTPClient = httpClient
	}
	return connect(ctx, t)
}

// ConnectTransport connects using an arbitrary MCP transport (tests use
// in-memory transports).
func ConnectTransport(ctx context.Context, t mcp.Transport) (*Client, error) {
	return connect(ctx, t)
}

func connect(ctx context.Context, t mcp.Transport) (*Client, error) {
	c := mcp.NewClient(&mcp.Implementation{Name: "llmpipe", Version: "0.1.0"}, nil)
	sess, err := c.Connect(ctx, t, nil)
	if err != nil {
		return nil, err
	}
	return &Client{session: sess}, nil
}

// Close closes the MCP session.
func (c *Client) Close() error {
	if c == nil || c.session == nil {
		return nil
	}
	return c.session.Close()
}

// Session exposes the underlying SDK session for advanced use.
func (c *Client) Session() *mcp.ClientSession {
	if c == nil {
		return nil
	}
	return c.session
}

// SetPrefix namespaces registered tool names as prefix_name.
func (c *Client) SetPrefix(prefix string) {
	if c != nil {
		c.prefix = prefix
	}
}

// ListTools returns the tools advertised by the server.
func (c *Client) ListTools(ctx context.Context) ([]mcp.Tool, error) {
	if c == nil || c.session == nil {
		return nil, fmt.Errorf("mcp: nil client")
	}
	var out []mcp.Tool
	cursor := ""
	for {
		res, err := c.session.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
		if err != nil {
			return nil, err
		}
		for _, t := range res.Tools {
			if t != nil {
				out = append(out, *t)
			}
		}
		if res.NextCursor == "" {
			break
		}
		cursor = res.NextCursor
	}
	return out, nil
}

// RegisterTools lists server tools and registers each into reg. Handlers call
// CallTool on the MCP session and return text content to the LLM.
func (c *Client) RegisterTools(ctx context.Context, reg *tools.Registry) ([]tools.Function, error) {
	listed, err := c.ListTools(ctx)
	if err != nil {
		return nil, err
	}
	var registered []tools.Function
	for _, t := range listed {
		fn, h := c.handlerFor(t)
		reg.Register(fn, h)
		registered = append(registered, fn)
	}
	return registered, nil
}

func (c *Client) handlerFor(t mcp.Tool) (tools.Function, tools.Handler) {
	name := t.Name
	if c.prefix != "" {
		name = c.prefix + "_" + t.Name
	}
	fn := tools.Function{
		Name:        name,
		Description: t.Description,
		Parameters:  schemaMap(t.InputSchema),
	}
	remoteName := t.Name
	sess := c.session
	h := func(ctx context.Context, call tools.Call) (tools.Result, error) {
		var args any
		if len(call.Args) > 0 {
			if err := json.Unmarshal(call.Args, &args); err != nil {
				return tools.Result{}, err
			}
		} else {
			args = map[string]any{}
		}
		res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: remoteName, Arguments: args})
		if err != nil {
			return tools.Result{}, err
		}
		return tools.Result{Content: resultText(res)}, nil
	}
	return fn, h
}

func schemaMap(v any) map[string]any {
	if v == nil {
		return map[string]any{"type": "object", "properties": map[string]any{}}
	}
	switch t := v.(type) {
	case map[string]any:
		return t
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return map[string]any{"type": "object", "properties": map[string]any{}}
		}
		var m map[string]any
		if json.Unmarshal(b, &m) != nil || m == nil {
			return map[string]any{"type": "object", "properties": map[string]any{}}
		}
		return m
	}
}

func resultText(res *mcp.CallToolResult) string {
	if res == nil {
		return ""
	}
	if res.StructuredContent != nil {
		if b, err := json.Marshal(res.StructuredContent); err == nil {
			return string(b)
		}
	}
	var parts []string
	for _, c := range res.Content {
		switch t := c.(type) {
		case *mcp.TextContent:
			parts = append(parts, t.Text)
		default:
			if b, err := json.Marshal(c); err == nil {
				parts = append(parts, string(b))
			}
		}
	}
	out := strings.Join(parts, "\n")
	if res.IsError && out == "" {
		return `{"error":"mcp tool failed"}`
	}
	return out
}
