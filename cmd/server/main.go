package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/xD0ri4nx/Raft/internal/raft"
	raftpb "github.com/xD0ri4nx/Raft/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

const loopback = "127.0.0.1"

var nodeID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type config struct {
	id, peers, dataDir string
	port, httpPort     int
}

func main() {
	var cfg config
	flag.StringVar(&cfg.id, "id", "", "unique node ID")
	flag.IntVar(&cfg.port, "port", 5001, "gRPC port on 127.0.0.1")
	flag.IntVar(&cfg.httpPort, "http-port", 8001, "HTTP port on 127.0.0.1")
	flag.StringVar(&cfg.peers, "peers", "", "comma-separated peers as id=127.0.0.1:port")
	flag.StringVar(&cfg.dataDir, "data-dir", "", "persistent state directory (default ./data/<id>)")
	debug := flag.Bool("debug", false, "show vote and log replication retry details")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config, logger *slog.Logger) error {
	if !nodeID.MatchString(cfg.id) {
		return errors.New("-id must contain only letters, digits, underscores, or hyphens")
	}
	if !validPort(cfg.port) || !validPort(cfg.httpPort) || cfg.port == cfg.httpPort {
		return errors.New("-port and -http-port must be distinct ports from 1 to 65535")
	}
	if cfg.dataDir == "" {
		cfg.dataDir = filepath.Join("data", cfg.id)
	}

	rpcAddress := net.JoinHostPort(loopback, strconv.Itoa(cfg.port))
	peerAddresses, err := parsePeers(cfg.peers, cfg.id, rpcAddress)
	if err != nil {
		return err
	}
	clients := make(map[string]raftpb.RaftClient, len(peerAddresses))
	// Retry loopback connections within an election timeout so a restarting
	// follower can receive heartbeats before it starts a new election.
	reconnect := backoff.DefaultConfig
	reconnect.BaseDelay = 25 * time.Millisecond
	reconnect.MaxDelay = 75 * time.Millisecond
	for id, address := range peerAddresses {
		conn, err := grpc.NewClient("passthrough:///"+address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: reconnect, MinConnectTimeout: 125 * time.Millisecond}),
		)
		if err != nil {
			return fmt.Errorf("create connection to %s: %w", id, err)
		}
		defer conn.Close()
		clients[id] = raftpb.NewRaftClient(conn)
	}

	rpcListener, err := net.Listen("tcp4", rpcAddress)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	defer rpcListener.Close()
	httpListener, err := net.Listen("tcp4", net.JoinHostPort(loopback, strconv.Itoa(cfg.httpPort)))
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	defer httpListener.Close()

	node, err := raft.NewNode(cfg.id, cfg.dataDir, clients, logger)
	if err != nil {
		return err
	}
	rpcServer := grpc.NewServer(grpc.WaitForHandlers(true))
	raftpb.RegisterRaftServer(rpcServer, node)
	defer rpcServer.Stop()
	httpServer := &http.Server{
		Handler: routes(node), ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
	}
	defer httpServer.Close()

	ctx, cancel := context.WithCancel(ctx)
	nodeDone := make(chan struct{})
	nodeResult := make(chan error, 1)
	defer func() {
		cancel()
		<-nodeDone
	}()
	serveErrors := make(chan error, 2)
	go func() { serveErrors <- rpcServer.Serve(rpcListener) }()
	go func() { serveErrors <- httpServer.Serve(httpListener) }()
	go func() {
		defer close(nodeDone)
		nodeResult <- node.Run(ctx)
	}()
	logger.Info("node listening", "node", cfg.id, "grpc", rpcListener.Addr(),
		"http", httpListener.Addr(), "data_dir", cfg.dataDir)
	select {
	case <-ctx.Done():
		return nil
	case err := <-serveErrors:
		return err
	case err := <-nodeResult:
		return err
	}
}

func validPort(port int) bool {
	return port >= 1 && port <= 65535
}

func parsePeers(raw, selfID, selfAddress string) (map[string]string, error) {
	peers := make(map[string]string)
	addresses := map[string]bool{selfAddress: true}
	if strings.TrimSpace(raw) == "" {
		return peers, nil
	}
	for _, spec := range strings.Split(raw, ",") {
		id, address, _ := strings.Cut(strings.TrimSpace(spec), "=")
		host, portText, err := net.SplitHostPort(address)
		port, portErr := strconv.Atoi(portText)
		if !nodeID.MatchString(id) || id == selfID || err != nil || host != loopback || portErr != nil || !validPort(port) {
			return nil, fmt.Errorf("invalid peer %q (expected another node's id=127.0.0.1:port)", spec)
		}
		address = net.JoinHostPort(host, strconv.Itoa(port))
		if _, exists := peers[id]; exists || addresses[address] {
			return nil, fmt.Errorf("duplicate peer ID or address in %q", spec)
		}
		peers[id] = address
		addresses[address] = true
	}
	return peers, nil
}

func routes(node *raft.Node) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, node.Snapshot())
	})
	propose := func(w http.ResponseWriter, r *http.Request) {
		command, leader, err := node.Propose(r.URL.Query().Get("cmd"))
		switch {
		case err == nil:
			writeJSON(w, http.StatusAccepted, command)
		case errors.Is(err, raft.ErrInvalidCommand):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		case errors.Is(err, raft.ErrNotLeader):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "leaderId": leader})
		default:
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Raft storage unavailable"})
		}
	}
	mux.HandleFunc("GET /propose", propose)
	mux.HandleFunc("HEAD /propose", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Allow", "GET, POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
	})
	mux.HandleFunc("POST /propose", propose)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
