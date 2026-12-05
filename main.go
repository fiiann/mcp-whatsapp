package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mdp/qrterminal/v3"
	mcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types/events"
)

const version = "0.1.0"

func main() {
	tightenUmask()
	cfg := LoadConfig()
	logf := log.New(os.Stderr, "mcp-whatsapp ", 0)

	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "pair":
			pairFlags := flag.NewFlagSet("pair", flag.ExitOnError)
			phone := pairFlags.String("phone", "", "pair by phone number instead of QR code")
			pairFlags.Parse(args[1:])
			if err := runPair(cfg, logf, *phone); err != nil {
				logf.Fatalf("pairing failed: %v", err)
			}
			return
		case "sync-daemon":
			// Long-running collector used by the hourly digest job. It keeps the
			// local SQLite store current and never speaks MCP.
			if err := runSyncDaemon(cfg, logf); err != nil {
				logf.Fatalf("sync daemon stopped: %v", err)
			}
			return
		case "digest-mcp":
			digestFlags := flag.NewFlagSet("digest-mcp", flag.ExitOnError)
			group := digestFlags.String("group", "", "group JID to expose (…@g.us)")
			digestFlags.Parse(args[1:])
			if err := RunDigestMCP(signalContext(), cfg, *group, logf); err != nil {
				logf.Fatalf("digest MCP stopped: %v", err)
			}
			return
		}
	}
	runServe(cfg, logf)
}

// signalContext returns a context cancelled on SIGINT/SIGTERM.
func signalContext() context.Context {
	ctx, _ := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	return ctx
}

// runSyncDaemon keeps one WhatsApp connection alive so the local store is
// current between hourly digest runs. Read-side consumers open SQLite directly
// and never create a second live WhatsApp connection.
func runSyncDaemon(cfg Config, logf *log.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := OpenStore(cfg.StoreDir)
	if err != nil {
		return fmt.Errorf("failed to open store: %v", err)
	}
	defer store.Close()

	container, err := sessionContainer(ctx, cfg, logf)
	if err != nil {
		return fmt.Errorf("failed to open session store: %v", err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("failed to load device: %v", err)
		}
		device = container.NewDevice()
	}

	client := whatsmeow.NewClient(device, newStderrLogger("whatsmeow", false))
	handler := &Handler{client: client, store: store, cfg: cfg, log: newStderrLogger("handler", false)}
	handler.Register()

	if client.Store.ID == nil {
		return fmt.Errorf("not paired: run `mcp-whatsapp pair` first")
	}

	var loggedOut atomic.Bool
	client.AddEventHandler(func(raw any) {
		if _, ok := raw.(*events.LoggedOut); ok {
			loggedOut.Store(true)
		}
	})

	if err := client.Connect(); err != nil {
		return fmt.Errorf("failed to connect: %v", err)
	}
	defer client.Disconnect()
	logf.Printf("sync daemon connected as %s; store=%s", client.Store.ID.User, cfg.StoreDir)

	// whatsmeow reconnects automatically. This monitor only exits on logout or
	// when the connection stays down long enough that a supervisor restart is
	// the more reliable recovery path.
	downSince := time.Time{}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logf.Printf("sync daemon shutting down")
			return nil
		case <-ticker.C:
			if loggedOut.Load() {
				return fmt.Errorf("WhatsApp logged this device out; re-pair required")
			}
			if client.IsConnected() && client.IsLoggedIn() {
				if !downSince.IsZero() {
					logf.Printf("sync daemon reconnected")
				}
				downSince = time.Time{}
				continue
			}
			if downSince.IsZero() {
				downSince = time.Now()
				logf.Printf("sync daemon connection down; waiting for reconnect")
				continue
			}
			if time.Since(downSince) > 5*time.Minute {
				return fmt.Errorf("WhatsApp connection down for over 5 minutes")
			}
		}
	}
}

// runServe runs the MCP stdio server; when a WhatsApp session exists the
// client also connects in the background so messages keep syncing.
func runServe(cfg Config, logf *log.Logger) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := OpenStore(cfg.StoreDir)
	if err != nil {
		logf.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	container, err := sessionContainer(ctx, cfg, logf)
	if err != nil {
		logf.Fatalf("failed to open session store: %v", err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			logf.Fatalf("failed to load device: %v", err)
		}
		device = container.NewDevice()
	}

	client := whatsmeow.NewClient(device, newStderrLogger("whatsmeow", false))
	handler := &Handler{client: client, store: store, cfg: cfg, log: newStderrLogger("handler", false)}
	handler.Register()

	server := mcp.NewServer(&mcp.Implementation{Name: "mcp-whatsapp", Version: version}, nil)
	handler.RegisterTools(server)

	if client.Store.ID != nil {
		if err := client.Connect(); err != nil {
			logf.Printf("failed to connect to WhatsApp (tools needing a live connection will fail): %v", err)
		} else {
			logf.Printf("connected to WhatsApp (%s)", client.Store.ID.User)
		}
	} else {
		logf.Printf("not paired yet: run `mcp-whatsapp pair` to link a device; read tools still work")
	}

	defer client.Disconnect()
	if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil {
		logf.Printf("MCP server stopped: %v", err)
	}
}

// runPair links a WhatsApp device via QR code or phone-number pairing code,
// then exits; the MCP server is run normally afterwards.
func runPair(cfg Config, logf *log.Logger, phone string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	container, err := sessionContainer(ctx, cfg, logf)
	if err != nil {
		return fmt.Errorf("failed to open session store: %v", err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("failed to load device: %v", err)
		}
		device = container.NewDevice()
	}

	client := whatsmeow.NewClient(device, newStderrLogger("whatsmeow", envIsTrue("MCP_WHATSAPP_DEBUG")))
	if client.Store.ID != nil {
		logf.Printf("already paired as %s; nothing to do", client.Store.ID.User)
		return nil
	}

	qrChan, err := client.GetQRChannel(ctx)
	if err != nil {
		return fmt.Errorf("failed to prepare QR channel: %v", err)
	}
	if err := client.Connect(); err != nil {
		return fmt.Errorf("failed to connect: %v", err)
	}
	defer client.Disconnect()

	if phone != "" {
		phone = strings.TrimPrefix(phone, "+")
		// The pairing code is only valid while the QR login websocket is up.
		first := <-qrChan
		if first.Event != "code" {
			return fmt.Errorf("unexpected QR channel event: %s (%v)", first.Event, first.Error)
		}
		code, err := client.PairPhone(ctx, phone, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
		if err != nil {
			return fmt.Errorf("failed to request pairing code: %v", err)
		}
		fmt.Fprintf(os.Stderr, "Enter this pairing code in WhatsApp on your phone:\n  Settings > Linked Devices > Link a Device > Link with phone number instead\n\n  %s\n\n(code expires quickly)\n", code)
	} else {
		fmt.Fprintln(os.Stderr, "Scan this QR code with WhatsApp: Settings > Linked Devices > Link a Device")
	}

	qrCount := 0
	for evt := range qrChan {
		switch {
		case evt == whatsmeow.QRChannelSuccess:
			logf.Printf("paired successfully as %s", client.Store.ID.User)
			// The server sends a 515 reconnect directive right after pairing.
			// Exiting before that reconnect settles can leave stale session
			// keys in the store, which fail with 401 on the next start.
			deadline := time.Now().Add(45 * time.Second)
			for time.Now().Before(deadline) {
				if client.IsConnected() && client.IsLoggedIn() {
					time.Sleep(2 * time.Second) // let the store finish persisting keys
					logf.Printf("session persisted; start the MCP server normally now")
					return nil
				}
				time.Sleep(500 * time.Millisecond)
			}
			return fmt.Errorf("paired but the post-pair reconnect did not settle; run `mcp-whatsapp pair` again")
		case evt.Event == "code":
			if phone == "" {
				qrCount++
				fmt.Fprintf(os.Stderr, "\033[2J\033[H")
				fmt.Fprintf(os.Stderr, "QR #%d generated at %s — scan the NEWEST code below (each expires in ~20s).\n", qrCount, time.Now().Format("15:04:05"))
				fmt.Fprintln(os.Stderr, "Tip: use a dark terminal background, full-screen window, font ~12pt. If scanning keeps failing, use ./scripts/pair-phone.sh +<number>.")
				qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stderr)
				fmt.Fprintln(os.Stderr, "(waiting for scan…)")
			}
		case evt.Error != nil:
			return fmt.Errorf("pairing failed: %v", evt.Error)
		default:
			return fmt.Errorf("pairing ended: %s", evt.Event)
		}
	}
	return fmt.Errorf("QR channel closed before pairing completed")
}

// sessionContainer opens the whatsmeow session database (pure-Go SQLite, so
// the binary builds and runs without CGO everywhere).
func sessionContainer(ctx context.Context, cfg Config, logf *log.Logger) (*sqlstore.Container, error) {
	if err := mkdirPrivate(cfg.StoreDir); err != nil {
		return nil, err
	}
	return sqlstore.New(ctx, "sqlite",
		"file:"+cfg.StoreDir+"/session.db?_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)",
		newStderrLogger("database", false))
}
