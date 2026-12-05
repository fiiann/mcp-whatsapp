package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Config holds runtime configuration sourced from the environment.
type Config struct {
	StoreDir  string          // SQLite + media directory
	ReadOnly  bool            // hides send/edit/delete tools
	Allowlist map[string]bool // recipient JID users allowed for sending; empty = allow all

	// ChatAllowlist restricts which chats are visible to read tools
	// (user parts); empty = all chats readable.
	ChatAllowlist map[string]bool

	// AutoMedia downloads attachments to the media dir as messages arrive.
	AutoMedia bool

	// Quiet suppresses per-message content previews in logs.
	Quiet bool

	// WebhookURL receives a POST per stored message (optional).
	WebhookURL string

	// MaxSendsPerMinute caps outgoing actions per rolling minute; 0 = default
	// (20), negative disables the limit.
	MaxSendsPerMinute int

	// OpenAI-compatible transcription endpoint (optional).
	// Example: https://api.groq.com/openai/v1/audio/transcriptions
	TranscribeURL   string
	TranscribeKey   string
	TranscribeModel string
}

func LoadConfig() Config {
	cfg := Config{
		StoreDir:        env("MCP_WHATSAPP_STORE_DIR", defaultStoreDir()),
		ReadOnly:        envIsTrue("MCP_WHATSAPP_READONLY"),
		TranscribeURL:   os.Getenv("MCP_WHATSAPP_TRANSCRIBE_URL"),
		TranscribeKey:   os.Getenv("MCP_WHATSAPP_TRANSCRIBE_KEY"),
		TranscribeModel: env("MCP_WHATSAPP_TRANSCRIBE_MODEL", "whisper-large-v3"),
	}
	cfg.Allowlist = parseAllowlist(os.Getenv("MCP_WHATSAPP_ALLOWLIST"))
	cfg.ChatAllowlist = parseAllowlist(os.Getenv("MCP_WHATSAPP_CHAT_ALLOWLIST"))
	cfg.AutoMedia = envIsTrue("MCP_WHATSAPP_AUTO_MEDIA")
	cfg.Quiet = envIsTrue("MCP_WHATSAPP_QUIET")
	cfg.WebhookURL = os.Getenv("MCP_WHATSAPP_WEBHOOK_URL")
	cfg.MaxSendsPerMinute = envInt("MCP_WHATSAPP_MAX_SENDS_PER_MINUTE", 20)
	return cfg
}

// defaultStoreDir resolves the per-user data directory so the binary can be
// launched by any MCP client from any working directory: one shared store,
// one WhatsApp session.
func defaultStoreDir() string {
	if x := os.Getenv("XDG_DATA_HOME"); x != "" {
		return filepath.Join(x, "mcp-whatsapp", "store")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "store"
	}
	return filepath.Join(home, ".local", "share", "mcp-whatsapp", "store")
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIsTrue(key string) bool {
	switch strings.ToLower(os.Getenv(key)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// chatAllowed checks a chat JID against the read-side allowlist. Group and
// broadcast list ids are their user parts, so they can be allowlisted too.
func (c Config) chatAllowed(chatJID string) bool {
	if len(c.ChatAllowlist) == 0 {
		return true
	}
	return c.ChatAllowlist[jidUserPart(chatJID)]
}

// parseAllowlist accepts a comma-separated list of phone numbers or JIDs and
// normalizes them to JID user parts (the bare number or group id).
func parseAllowlist(raw string) map[string]bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := make(map[string]bool)
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		entry = strings.TrimPrefix(entry, "+")
		if at := strings.IndexByte(entry, '@'); at > 0 {
			entry = entry[:at]
		}
		entry = strings.TrimSuffix(entry, ":")
		if entry != "" {
			out[entry] = true
		}
	}
	return out
}

// allowed checks a recipient JID user part against the allowlist.
func (c Config) allowed(recipientUser string) bool {
	if len(c.Allowlist) == 0 {
		return true
	}
	return c.Allowlist[recipientUser]
}
