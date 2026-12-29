package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/1337kid/MajorProject/internal/node"
	"github.com/1337kid/MajorProject/internal/server"
	"go.etcd.io/raft/v3"
)

func main() {
	id := flag.Uint64("id", 0, "unique Raft node ID")
	roleFlag := flag.String("role", "ser", "replica role: ser or lor")
	raftAddr := flag.String("raft-addr", "", "TCP listen address for Raft messages")
	httpAddr := flag.String("http-addr", ":8080", "HTTP/JSON listen address")
	dataDir := flag.String("data-dir", "", "directory for this node's WAL and RocksDB data")
	peersFlag := flag.String("peers", "", "Raft peer addresses: id=host:port,id=host:port (include this node)")
	peerRolesFlag := flag.String("peer-roles", "", "replica roles: id=ser,id=lor (defaults unspecified peers to ser)")
	flag.Parse()

	if *id == 0 || *raftAddr == "" || *dataDir == "" || *peersFlag == "" {
		flag.Usage()
		os.Exit(2)
	}
	role, err := node.ParseReplicaRole(*roleFlag)
	if err != nil {
		fail(err)
	}
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		fail(err)
	}
	if _, ok := peers[*id]; !ok {
		peers[*id] = *raftAddr
	}
	peerRoles, err := parsePeerRoles(*peerRolesFlag)
	if err != nil {
		fail(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err = server.Run(ctx, server.Config{
		ID:        *id,
		Role:      role,
		RaftAddr:  *raftAddr,
		HTTPAddr:  *httpAddr,
		DataDir:   *dataDir,
		Peers:     peers,
		PeerRoles: peerRoles,
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		fail(err)
	}
}

func parsePeers(raw string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	for _, field := range strings.Split(raw, ",") {
		pair := strings.SplitN(strings.TrimSpace(field), "=", 2)
		if len(pair) != 2 || pair[1] == "" {
			return nil, fmt.Errorf("invalid peer %q; expected id=host:port", field)
		}
		id, err := strconv.ParseUint(pair[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("invalid peer ID in %q", field)
		}
		if _, exists := out[id]; exists {
			return nil, fmt.Errorf("duplicate peer ID %d", id)
		}
		out[id] = pair[1]
	}
	return out, nil
}

func parsePeerRoles(raw string) (map[uint64]raft.ReplicaRole, error) {
	out := make(map[uint64]raft.ReplicaRole)
	if strings.TrimSpace(raw) == "" {
		return out, nil
	}
	for _, field := range strings.Split(raw, ",") {
		pair := strings.SplitN(strings.TrimSpace(field), "=", 2)
		if len(pair) != 2 {
			return nil, fmt.Errorf("invalid peer role %q; expected id=ser or id=lor", field)
		}
		id, err := strconv.ParseUint(pair[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("invalid peer ID in role %q", field)
		}
		role, err := node.ParseReplicaRole(pair[1])
		if err != nil {
			return nil, err
		}
		if _, exists := out[id]; exists {
			return nil, fmt.Errorf("duplicate peer role for node %d", id)
		}
		out[id] = role
	}
	return out, nil
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "server:", err)
	os.Exit(1)
}
