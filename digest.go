package main

import (
	"context"
	"fmt"
	"strings"

	mcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mau.fi/whatsmeow/types"
)

// digestScope is the only chat the digest MCP server can see. It is resolved
// once at startup and never taken from a tool argument.
type digestScope struct {
	store *Store
	jid   types.JID
	raw   string
}

// newDigestScope validates a group JID and opens the store.
func newDigestScope(store *Store, raw string) (*digestScope, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("group JID is required (…@g.us)")
	}
	if !strings.Contains(raw, "@") {
		raw += "@g.us"
	}
	jid, err := types.ParseJID(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid group JID %q: %v", raw, err)
	}
	if jid.Server != types.GroupServer {
		return nil, fmt.Errorf("digest scope must be a group JID (…@g.us), got %q", raw)
	}
	return &digestScope{store: store, jid: jid, raw: jid.String()}, nil
}

// RunDigestMCP serves the offline, read-only MCP surface used by Codex. It never
// creates a WhatsApp client, so it cannot connect, send, or mark messages read.
func RunDigestMCP(ctx context.Context, cfg Config, group string, logf interface {
	Printf(string, ...any)
}) error {
	store, err := OpenStoreReadOnly(cfg.StoreDir)
	if err != nil {
		return fmt.Errorf("failed to open store: %v", err)
	}
	defer store.Close()

	scope, err := newDigestScope(store, group)
	if err != nil {
		return err
	}

	server := mcp.NewServer(&mcp.Implementation{Name: "mcp-whatsapp-digest", Version: version}, nil)
	scope.RegisterTools(server)
	logf.Printf("digest MCP ready (offline, read-only) for group %s", scope.raw)
	return server.Run(ctx, &mcp.StdioTransport{})
}

// RegisterTools exposes only store-backed reads scoped to one group.
func (d *digestScope) RegisterTools(server *mcp.Server) {
	mcp.AddTool(server, &mcp.Tool{
		Name: "list_group_messages",
		Description: "List stored messages from the configured WhatsApp group, oldest first. " +
			"Read-only; no WhatsApp connection is used. Deleted messages are excluded.",
	}, d.toolListMessages)

	mcp.AddTool(server, &mcp.Tool{
		Name: "get_group_metadata",
		Description: "Get the configured group's name, JID, stored message count and latest message time. " +
			"Read-only; no WhatsApp connection is used.",
	}, d.toolGetMetadata)

	mcp.AddTool(server, &mcp.Tool{
		Name: "get_message_context",
		Description: "Get messages immediately before and after one message in the configured group. " +
			"Use it to resolve references such as quoted replies. Read-only.",
	}, d.toolGetContext)
}

type digestListIn struct {
	After  string `json:"after,omitempty" jsonschema:"ISO-8601 timestamp: only messages after this"`
	Before string `json:"before,omitempty" jsonschema:"ISO-8601 timestamp: only messages before this"`
	Query  string `json:"query,omitempty" jsonschema:"optional case-insensitive text filter"`
	Limit  int    `json:"limit,omitempty" jsonschema:"maximum messages to return (default 50, max 200)"`
	Page   int    `json:"page,omitempty" jsonschema:"page number (default 0)"`
}

type digestContextIn struct {
	MessageID string `json:"message_id" jsonschema:"the message ID"`
	Before    int    `json:"before,omitempty" jsonschema:"messages before the target (default 5, max 20)"`
	After     int    `json:"after,omitempty" jsonschema:"messages after the target (default 5, max 20)"`
}

func (d *digestScope) toolListMessages(ctx context.Context, req *mcp.CallToolRequest, in digestListIn) (*mcp.CallToolResult, any, error) {
	rows, err := d.store.ListDigestMessages(ctx, d.raw, in.After, in.Before, in.Query, in.Limit, in.Page)
	if err != nil {
		return fail("%v", err)
	}
	out := make([]map[string]any, 0, len(rows))
	for _, m := range rows {
		out = append(out, msgToMap(m))
	}
	return ok(map[string]any{"group_jid": d.raw, "messages": out})
}

func (d *digestScope) toolGetMetadata(ctx context.Context, req *mcp.CallToolRequest, in struct{}) (*mcp.CallToolResult, any, error) {
	name := d.store.GetChatName(ctx, d.raw)
	count, latest, err := d.store.ChatStats(ctx, d.raw)
	if err != nil {
		return fail("database error: %v", err)
	}
	return ok(map[string]any{
		"group_jid":       d.raw,
		"group_name":      name,
		"message_count":   count,
		"last_message_at": isoTime(latest),
	})
}

func (d *digestScope) toolGetContext(ctx context.Context, req *mcp.CallToolRequest, in digestContextIn) (*mcp.CallToolResult, any, error) {
	if in.MessageID == "" {
		return fail("message_id is required")
	}
	target, err := d.store.GetMessage(ctx, d.raw, in.MessageID)
	if err != nil {
		return fail("database error: %v", err)
	}
	if target == nil || target.Deleted {
		return fail("message %s not found in the configured group", in.MessageID)
	}
	before, err := d.store.GetMessagesAround(ctx, d.raw, target.Timestamp, true, clampInt(in.Before, 5, 20))
	if err != nil {
		return fail("database error: %v", err)
	}
	after, err := d.store.GetMessagesAround(ctx, d.raw, target.Timestamp, false, clampInt(in.After, 5, 20))
	if err != nil {
		return fail("database error: %v", err)
	}
	out := make([]map[string]any, 0, len(before)+1+len(after))
	for _, m := range before {
		out = append(out, msgToMap(m))
	}
	out = append(out, msgToMap(target))
	for _, m := range after {
		out = append(out, msgToMap(m))
	}
	return ok(map[string]any{"group_jid": d.raw, "messages": out})
}
