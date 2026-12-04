package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	defaultDialTimeout           = 2 * time.Second
	defaultWriteTimeout          = 5 * time.Second
	defaultSendQueueSize         = 256
	defaultKeepAlive             = 15 * time.Second
	defaultInitialReconnectDelay = 50 * time.Millisecond
	defaultMaxReconnectDelay     = 1 * time.Second
)

var (
	// ErrInvalidConfig is returned when TCPTransport configuration is incomplete.
	ErrInvalidConfig = errors.New("transport: invalid configuration")
	// ErrMissingHandler is returned when Start is called without a MessageHandler.
	ErrMissingHandler = errors.New("transport: missing message handler")
	// ErrNotStarted is returned when Send is called before Start.
	ErrNotStarted = errors.New("transport: not started")
	// ErrClosed is returned when operating on a closed TCPTransport.
	ErrClosed = errors.New("transport: closed")
)

// MessageHandler processes inbound Raft messages received over TCP.
// *node.Driver satisfies this interface.
type MessageHandler interface {
	Step(ctx context.Context, msg *pb.Message) error
}

// PeerReporter receives asynchronous peer delivery failure notifications.
// *node.Driver satisfies this interface.
type PeerReporter interface {
	ReportUnreachable(id uint64)
	ReportSnapshot(id uint64, status raft.SnapshotStatus)
}

// Config configures a TCPTransport instance for one Raft node.
type Config struct {
	LocalID               uint64
	ListenAddr            string
	Peers                 map[uint64]string
	Handler               MessageHandler
	Reporter              PeerReporter
	DialTimeout           time.Duration
	WriteTimeout          time.Duration
	SendQueueSize         int
	MaxMessageBytes       int
	InitialReconnectDelay time.Duration
	MaxReconnectDelay     time.Duration
}

// TCPTransport implements node.Transport using length-prefixed, CRC32C-checked
// protobuf frames over persistent per-peer TCP connections.
type TCPTransport struct {
	localID         uint64
	listener        net.Listener
	dialTimeout     time.Duration
	writeTimeout    time.Duration
	sendQueueSize   int
	maxMessageBytes int
	initialBackoff  time.Duration
	maxBackoff      time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.RWMutex
	handler    MessageHandler
	reporterMu sync.RWMutex
	reporter   PeerReporter
	peers      map[uint64]*peerSender
	conns      map[net.Conn]struct{}
	started    bool
	closed     bool

	wg sync.WaitGroup
}

type outboundItem struct {
	frame  []byte
	isSnap bool
}

type peerSender struct {
	id        uint64
	addr      string
	transport *TCPTransport
	ch        chan outboundItem

	ctx    context.Context
	cancel context.CancelFunc

	connMu   sync.Mutex
	conn     net.Conn
	readerWg sync.WaitGroup
}

// NewTCP creates a TCPTransport and binds its TCP listener immediately so
// Addr() is available before Start() is called.
func NewTCP(cfg Config) (*TCPTransport, error) {
	if cfg.LocalID == 0 {
		return nil, fmt.Errorf("%w: LocalID must be non-zero", ErrInvalidConfig)
	}
	if cfg.ListenAddr == "" {
		return nil, fmt.Errorf("%w: ListenAddr must be non-empty", ErrInvalidConfig)
	}

	lc := net.ListenConfig{KeepAlive: defaultKeepAlive}
	ln, err := lc.Listen(context.Background(), "tcp", cfg.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen on %q: %w", cfg.ListenAddr, err)
	}

	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	queueSize := cfg.SendQueueSize
	if queueSize <= 0 {
		queueSize = defaultSendQueueSize
	}
	maxBytes := cfg.MaxMessageBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxMessageBytes
	}
	initialBackoff := cfg.InitialReconnectDelay
	if initialBackoff <= 0 {
		initialBackoff = defaultInitialReconnectDelay
	}
	maxBackoff := cfg.MaxReconnectDelay
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxReconnectDelay
	}
	if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &TCPTransport{
		localID:         cfg.LocalID,
		listener:        ln,
		dialTimeout:     dialTimeout,
		writeTimeout:    writeTimeout,
		sendQueueSize:   queueSize,
		maxMessageBytes: maxBytes,
		initialBackoff:  initialBackoff,
		maxBackoff:      maxBackoff,
		ctx:             ctx,
		cancel:          cancel,
		handler:         cfg.Handler,
		reporter:        cfg.Reporter,
		peers:           make(map[uint64]*peerSender, len(cfg.Peers)),
		conns:           make(map[net.Conn]struct{}),
	}

	for id, addr := range cfg.Peers {
		if id == 0 || id == cfg.LocalID || addr == "" {
			continue
		}
		t.peers[id] = t.newPeerSender(id, addr)
	}

	return t, nil
}

// Addr returns the bound listener address.
func (t *TCPTransport) Addr() net.Addr {
	return t.listener.Addr()
}

// SetHandler sets the inbound message handler (typically *node.Driver).
func (t *TCPTransport) SetHandler(h MessageHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handler = h
}

// SetReporter sets the peer reachability/snapshot reporter (typically *node.Driver).
func (t *TCPTransport) SetReporter(r PeerReporter) {
	t.reporterMu.Lock()
	defer t.reporterMu.Unlock()
	t.reporter = r
}

// Start begins accepting inbound connections and running outbound peer senders.
// Calling Start more than once after it has started is a no-op.
func (t *TCPTransport) Start() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrClosed
	}
	if t.started {
		return nil
	}
	if t.handler == nil {
		return ErrMissingHandler
	}

	t.started = true
	t.wg.Add(1)
	go t.acceptLoop()

	for _, ps := range t.peers {
		t.wg.Add(1)
		go ps.run()
	}
	return nil
}

// SetPeer adds or updates the network address for a remote peer ID.
func (t *TCPTransport) SetPeer(id uint64, addr string) error {
	if id == 0 || id == t.localID || addr == "" {
		return fmt.Errorf("%w: invalid peer (%d, %q)", ErrInvalidConfig, id, addr)
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return ErrClosed
	}
	if existing, ok := t.peers[id]; ok {
		if existing.addr == addr {
			t.mu.Unlock()
			return nil
		}
		existing.stop()
	}

	ps := t.newPeerSender(id, addr)
	t.peers[id] = ps
	if t.started {
		t.wg.Add(1)
		go ps.run()
	}
	t.mu.Unlock()
	return nil
}

// RemovePeer removes a peer and shuts down its outbound sender.
func (t *TCPTransport) RemovePeer(id uint64) {
	t.mu.Lock()
	ps, ok := t.peers[id]
	if ok {
		delete(t.peers, id)
	}
	t.mu.Unlock()
	if ok {
		ps.stop()
	}
}

// PeerAddr returns the configured address for id, if present.
func (t *TCPTransport) PeerAddr(id uint64) (string, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	ps, ok := t.peers[id]
	if !ok {
		return "", false
	}
	return ps.addr, true
}

// Send implements node.Transport. It serializes each Raft message and queues it
// to the destination peer's worker without blocking on network I/O. Transient
// per-peer delivery failures are reported via PeerReporter rather than failing
// Send and halting the Raft Ready loop.
func (t *TCPTransport) Send(msgs []*pb.Message) error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.closed {
		return ErrClosed
	}
	if !t.started {
		return ErrNotStarted
	}

	for _, msg := range msgs {
		if msg == nil {
			return ErrNilMessage
		}
		to := msg.GetTo()
		if to == t.localID {
			cloned := proto.Clone(msg).(*pb.Message)
			handler := t.handler
			t.wg.Add(1)
			go func() {
				defer t.wg.Done()
				_ = handler.Step(t.ctx, cloned)
			}()
			continue
		}

		ps := t.peers[to]
		if ps == nil {
			t.reportUnreachable(to)
			if msg.GetType() == pb.MsgSnap {
				t.reportSnapshot(to, raft.SnapshotFailure)
			}
			continue
		}

		frame, err := MarshalFrame(msg, t.maxMessageBytes)
		if err != nil {
			return err
		}

		item := outboundItem{
			frame:  frame,
			isSnap: msg.GetType() == pb.MsgSnap,
		}
		select {
		case ps.ch <- item:
		default:
			t.reportUnreachable(to)
			if item.isSnap {
				t.reportSnapshot(to, raft.SnapshotFailure)
			}
		}
	}
	return nil
}

// Close shuts down the listener, stops all peer workers, closes active
// connections, and waits for all transport goroutines to exit.
func (t *TCPTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.cancel()

	err := t.listener.Close()
	for conn := range t.conns {
		_ = conn.Close()
	}
	for _, ps := range t.peers {
		ps.stop()
	}
	t.mu.Unlock()

	t.wg.Wait()
	return err
}

func (t *TCPTransport) newPeerSender(id uint64, addr string) *peerSender {
	ctx, cancel := context.WithCancel(t.ctx)
	return &peerSender{
		id:        id,
		addr:      addr,
		transport: t,
		ch:        make(chan outboundItem, t.sendQueueSize),
		ctx:       ctx,
		cancel:    cancel,
	}
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			return
		}

		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			_ = conn.Close()
			return
		}
		t.conns[conn] = struct{}{}
		t.wg.Add(1)
		go t.handleConn(conn)
		t.mu.Unlock()
	}
}

func (t *TCPTransport) handleConn(conn net.Conn) {
	defer func() {
		t.mu.Lock()
		delete(t.conns, conn)
		t.mu.Unlock()
		_ = conn.Close()
		t.wg.Done()
	}()

	for {
		msg, err := DecodeMessage(conn, t.maxMessageBytes)
		if err != nil {
			return
		}
		if msg.GetTo() != t.localID {
			continue
		}

		t.mu.RLock()
		handler := t.handler
		closed := t.closed
		t.mu.RUnlock()
		if closed || handler == nil {
			return
		}
		if err := handler.Step(t.ctx, msg); err != nil && t.ctx.Err() != nil {
			return
		}
	}
}

func (t *TCPTransport) reportUnreachable(id uint64) {
	r := t.getReporter()
	if r != nil {
		r.ReportUnreachable(id)
	}
}

func (t *TCPTransport) reportSnapshot(id uint64, status raft.SnapshotStatus) {
	r := t.getReporter()
	if r != nil {
		r.ReportSnapshot(id, status)
	}
}

func (t *TCPTransport) getReporter() PeerReporter {
	t.reporterMu.RLock()
	defer t.reporterMu.RUnlock()
	return t.reporter
}

func (ps *peerSender) run() {
	defer func() {
		ps.closeConn()
		ps.readerWg.Wait()
		ps.transport.wg.Done()
	}()

	backoff := ps.transport.initialBackoff
	for {
		select {
		case <-ps.ctx.Done():
			return
		case item := <-ps.ch:
			if err := ps.sendItem(item); err != nil {
				if ps.ctx.Err() != nil {
					return
				}
				ps.transport.reportUnreachable(ps.id)
				if item.isSnap {
					ps.transport.reportSnapshot(ps.id, raft.SnapshotFailure)
				}
				timer := time.NewTimer(backoff)
				select {
				case <-ps.ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				backoff *= 2
				if backoff > ps.transport.maxBackoff {
					backoff = ps.transport.maxBackoff
				}
				continue
			}
			backoff = ps.transport.initialBackoff
		}
	}
}

func (ps *peerSender) sendItem(item outboundItem) error {
	if conn := ps.getConn(); conn != nil {
		if err := ps.writeWithTimeout(conn, item.frame); err == nil {
			return nil
		}
		ps.closeConn()
	}

	if ps.ctx.Err() != nil {
		return ps.ctx.Err()
	}

	conn, err := ps.dial()
	if err != nil {
		return err
	}
	if err := ps.writeWithTimeout(conn, item.frame); err != nil {
		ps.closeConn()
		return err
	}
	return nil
}

func (ps *peerSender) dial() (net.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ps.ctx, ps.transport.dialTimeout)
	defer cancel()

	dialer := net.Dialer{KeepAlive: defaultKeepAlive}
	conn, err := dialer.DialContext(dialCtx, "tcp", ps.addr)
	if err != nil {
		return nil, err
	}

	ps.connMu.Lock()
	if ps.ctx.Err() != nil {
		ps.connMu.Unlock()
		_ = conn.Close()
		return nil, ps.ctx.Err()
	}
	if ps.conn != nil {
		_ = ps.conn.Close()
	}
	ps.conn = conn
	ps.readerWg.Add(1)
	go ps.watchConnClose(conn)
	ps.connMu.Unlock()
	return conn, nil
}

func (ps *peerSender) writeWithTimeout(conn net.Conn, frame []byte) error {
	if err := conn.SetWriteDeadline(time.Now().Add(ps.transport.writeTimeout)); err != nil {
		return err
	}
	return writeAll(conn, frame)
}

func (ps *peerSender) getConn() net.Conn {
	ps.connMu.Lock()
	defer ps.connMu.Unlock()
	return ps.conn
}

func (ps *peerSender) watchConnClose(conn net.Conn) {
	defer ps.readerWg.Done()
	var buf [1]byte
	for {
		if _, err := conn.Read(buf[:]); err != nil {
			ps.closeConnIf(conn)
			return
		}
	}
}

func (ps *peerSender) closeConnIf(target net.Conn) {
	ps.connMu.Lock()
	var toClose net.Conn
	if ps.conn == target {
		toClose = ps.conn
		ps.conn = nil
	}
	ps.connMu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (ps *peerSender) closeConn() {
	ps.connMu.Lock()
	conn := ps.conn
	ps.conn = nil
	ps.connMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (ps *peerSender) stop() {
	ps.cancel()
	ps.closeConn()
}
