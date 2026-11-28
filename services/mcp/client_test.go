package mcp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/rohitdas13595/llmpipe/llmpipetest"
	"github.com/rohitdas13595/llmpipe/processors/tools"
	mcpsvc "github.com/rohitdas13595/llmpipe/services/mcp"
)

func startInProcess(t *testing.T) (*mcpsvc.Client, func()) {
	t.Helper()
	ctx := context.Background()
	server := mcp.NewServer(&mcp.Implementation{Name: "test-mcp", Version: "v1"}, nil)
	mcp.AddTool(server, &mcp.Tool{
		Name:        "echo",
		Description: "Echo a message",
	}, func(_ context.Context, _ *mcp.CallToolRequest, args struct {
		Message string `json:"message" jsonschema:"the message to echo"`
	}) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "echo:" + args.Message}},
		}, nil, nil
	})
	mcp.AddTool(server, &mcp.Tool{
		Name:        "add",
		Description: "Add two numbers",
	}, func(_ context.Context, _ *mcp.CallToolRequest, args struct {
		A int `json:"a"`
		B int `json:"b"`
	}) (*mcp.CallToolResult, any, error) {
		sum := args.A + args.B
		b, _ := json.Marshal(map[string]int{"sum": sum})
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	t1, t2 := mcp.NewInMemoryTransports()
	ss, err := server.Connect(ctx, t1, nil)
	if err != nil {
		t.Fatal(err)
	}
	client, err := mcpsvc.ConnectTransport(ctx, t2)
	if err != nil {
		t.Fatal(err)
	}
	return client, func() {
		_ = client.Close()
		_ = ss.Close()
	}
}

func TestRegisterToolsAndCall(t *testing.T) {
	client, cleanup := startInProcess(t)
	defer cleanup()

	listed, err := client.ListTools(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) < 2 {
		t.Fatalf("tools = %#v", listed)
	}

	reg := tools.NewRegistry()
	fns, err := client.RegisterTools(context.Background(), reg)
	if err != nil {
		t.Fatal(err)
	}
	if len(fns) < 2 {
		t.Fatalf("registered = %#v", fns)
	}

	_, h, _, ok := reg.Lookup("echo")
	if !ok {
		t.Fatal("echo not registered")
	}
	res, err := h(context.Background(), tools.Call{
		ID: "1", Name: "echo", Args: json.RawMessage(`{"message":"hi"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Content != "echo:hi" {
		t.Fatalf("content = %q", res.Content)
	}
}

func TestConnectHTTPStreamable(t *testing.T) {
	ctx := context.Background()
	server := mcp.NewServer(&mcp.Implementation{Name: "http-mcp", Version: "v1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "ping", Description: "ping"},
		func(_ context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	client, err := mcpsvc.ConnectHTTP(ctx, srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	reg := tools.NewRegistry()
	if _, err := client.RegisterTools(ctx, reg); err != nil {
		t.Fatal(err)
	}
	_, h, _, ok := reg.Lookup("ping")
	if !ok {
		t.Fatal("ping missing")
	}
	res, err := h(ctx, tools.Call{ID: "1", Name: "ping", Args: json.RawMessage(`{}`)})
	if err != nil || res.Content != "pong" {
		t.Fatalf("res=%#v err=%v", res, err)
	}
}

func TestMCPToolViaFakeLLMScenario(t *testing.T) {
	client, cleanup := startInProcess(t)
	defer cleanup()

	reg := tools.NewRegistry()
	if _, err := client.RegisterTools(context.Background(), reg); err != nil {
		t.Fatal(err)
	}

	s := llmpipetest.NewScenario(t,
		llmpipetest.WithLLMTurns(llmpipetest.LLMTurn{
			ToolCalls: []llmpipetest.ToolCallScript{{
				ID: "c1", Name: "add", Args: json.RawMessage(`{"a":2,"b":3}`),
			}},
			FollowUpText: "The sum is 5.",
		}),
	)
	s.LLM.SetRegistry(reg)
	s.Run(
		llmpipetest.UserSays("add please"),
		llmpipetest.ExpectAssistantContext("sum is 5"),
	)
}
