package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/cyxabima/minimal-p2p-library-in-go/p2p"
)

const (
	defaultStorageDir   = "p2p_data"
	blueprintRequestTTL = 30 * time.Second
	eventBufferSize     = 256
)

type FileShareApp struct {
	listenAddr string
	storageDir string
	swarm      *p2p.SwarmManager

	// One session per file, keyed by its info hash.
	sessions map[string]*FileSession
	// wants are hashes we asked for but have not received yet.
	wants map[string]bool
	// pendingBlueprint stops a random peer pushing us an unrequested blueprint.
	pendingBlueprint map[blueprintRequestKey]time.Time

	// logger is injectable so a TUI can keep diagnostics off the terminal.
	logger   Logger
	loggerMu sync.RWMutex

	// stopCh ends the request engine; wg joins the app-owned goroutines.
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	// events is a non-blocking progress stream for a UI. A slow consumer drops
	// events rather than stalling downloads.
	events     chan Event
	eventsMu   sync.RWMutex
	eventsDone bool
	eventsOnce sync.Once

	// disconnectHook lets the runtime clear dial tracking when a peer drops so
	// discovery/manual reconnect loops can try again.
	disconnectHookMu sync.RWMutex
	disconnectHook   func(net.Addr)

	mu sync.RWMutex
}

func NewFileShareApp(listenAddr, storageDir string) (*FileShareApp, error) {
	if storageDir == "" {
		storageDir = defaultStorageDir
	}

	app := FileShareApp{
		listenAddr:       listenAddr,
		storageDir:       storageDir,
		sessions:         make(map[string]*FileSession),
		wants:            make(map[string]bool),
		pendingBlueprint: make(map[blueprintRequestKey]time.Time),
		logger:           loggerOr(nil),
		stopCh:           make(chan struct{}),
		events:           make(chan Event, eventBufferSize),
	}

	// Encoder/Decoder are left unset on purpose: the p2p library supplies the
	// built-in length-prefixed codec.
	transport, err := p2p.NewTCPTransport(p2p.TCPTransportOpts{
		ListenAddr:    listenAddr,
		HandshakeFunc: ProtocolHandshake,
	})
	if err != nil {
		return nil, err
	}

	swarm, err := p2p.NewSwarmManager(p2p.SwarmManagerOpts{
		Transport:        transport,
		OnMessage:        app.onMessage,
		OnPeerConnect:    app.OnPeerConnect,
		OnPeerDisconnect: app.OnPeerDisconnect,
	})
	if err != nil {
		return nil, err
	}
	app.swarm = swarm

	return &app, nil
}

// SetLogger redirects diagnostics from the app, swarm and transport. Passing
// nil restores the default stderr logger. It is safe to call after Start.
func (app *FileShareApp) SetLogger(l Logger) {
	l = loggerOr(l)

	app.loggerMu.Lock()
	app.logger = l
	app.loggerMu.Unlock()

	app.swarm.SetLogger(l)
}

// SetDisconnectHook registers a callback for peer disconnects. The runtime uses
// it to clear dial tracking so a dropped peer can be rediscovered/retried.
func (app *FileShareApp) SetDisconnectHook(fn func(net.Addr)) {
	app.disconnectHookMu.Lock()
	app.disconnectHook = fn
	app.disconnectHookMu.Unlock()
}

func (app *FileShareApp) logf(format string, args ...any) {
	app.loggerMu.RLock()
	l := app.logger
	app.loggerMu.RUnlock()
	l.Printf(format, args...)
}

// Events returns the read side of the progress stream. It is closed by Wait.
func (app *FileShareApp) Events() <-chan Event {
	return app.events
}

// emit never blocks the data path: a slow or absent UI drops events instead
// of holding up chunk handling.
func (app *FileShareApp) emit(e Event) {
	app.eventsMu.RLock()
	defer app.eventsMu.RUnlock()
	if app.eventsDone {
		return
	}
	select {
	case app.events <- e:
	default:
	}
}

func (app *FileShareApp) closeEvents() {
	app.eventsOnce.Do(func() {
		app.eventsMu.Lock()
		defer app.eventsMu.Unlock()
		app.eventsDone = true
		close(app.events)
	})
}

// Stop ends the request engine and closes the swarm. It is non-blocking and
// idempotent, so a UI can call it from any goroutine. Use Wait to join.
func (app *FileShareApp) Stop() error {
	app.stopOnce.Do(func() { close(app.stopCh) })
	return app.swarm.Stop()
}

// Wait blocks until Stop has been called and every app goroutine has exited,
// then closes the Events channel. Calling Wait without Stop blocks forever.
func (app *FileShareApp) Wait() {
	app.wg.Wait()
	app.swarm.Wait()
	app.closeEvents()
}

// AddSeed hashes a file and starts sharing it. The source file is opened
// read-only: os.Create would truncate the very file we are sharing.
func (app *FileShareApp) AddSeed(path string, chunkSize uint32) (*FileSession, error) {
	b, err := BuildBlueprint(path, chunkSize)
	if err != nil {
		return nil, err
	}

	disk, err := OpenDiskManger(path, b.FileSize, b.ChunkSize)
	if err != nil {
		return nil, err
	}
	if err := SaveBlueprint(app.storageDir, b); err != nil {
		_ = disk.Close()
		return nil, err
	}
	s, err := app.installSession(b, disk, true, "")
	if err != nil {
		_ = disk.Close()
		return nil, err
	}
	return s, nil
}

// LoadSeedFile is the CLI-shaped wrapper kept for callers that only need the
// blueprint.
func (app *FileShareApp) LoadSeedFile(path string, chunkSize uint32) (*Blueprint, error) {
	s, err := app.AddSeed(path, chunkSize)
	if err != nil {
		return nil, err
	}
	return s.Blueprint, nil
}

// downloadPath keeps a peer-supplied file inside its own hash-scoped folder.
// Two different files with the same name must not overwrite each other.
func (app *FileShareApp) downloadPath(b *Blueprint) (string, error) {
	name, err := safeFileName(b.FileName)
	if err != nil {
		return "", err
	}

	dir := filepath.Join(app.storageDir, "downloads", shortHash(b.InfoHash))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return filepath.Join(dir, name), nil
}

func (app *FileShareApp) Start() {
	app.wg.Add(2)

	// Start the network listening loop.
	go func() {
		defer app.wg.Done()
		err := app.swarm.Start()
		if err != nil && !errors.Is(err, net.ErrClosed) {
			app.logf("file share app: swarm stopped: %v", err)
			app.emit(Event{Type: Error, Err: err})
		}
	}()

	// Start the background download strategy loop.
	go func() {
		defer app.wg.Done()
		app.StartRequestEngine()
	}()
}

// peerAddrString is nil-safe so tests and early callbacks can still emit.
func peerAddrString(peer p2p.Peer) string {
	if peer == nil {
		return ""
	}
	if addr := peer.RemoteAddr(); addr != nil {
		return addr.String()
	}
	return ""
}

// onMessage parses the V2 header and routes the message to the right session.
func (app *FileShareApp) onMessage(msg p2p.Message) error {
	wm, err := parsePayload(msg.Payload)
	if err != nil {
		app.dropMalformedPeer(msg.Peer, msg.Payload, err)
		return nil
	}

	var handlerErr error
	switch wm.Type {
	case MsgBitfield:
		handlerErr = app.handleBitfield(msg.Peer, wm.Hash, wm.Body)
	case MsgHave:
		handlerErr = app.handleHave(msg.Peer, wm.Hash, wm.Body)
	case MsgRequest:
		handlerErr = app.handleRequest(msg.Peer, wm.Hash, wm.Body)
	case MsgPiece:
		handlerErr = app.handlePiece(msg.Peer, wm.Hash, wm.Body)
	case MsgGetBlueprint:
		handlerErr = app.handleGetBlueprint(msg.Peer, wm.Hash)
	case MsgBlueprint:
		handlerErr = app.handleBlueprint(msg.Peer, wm.Hash, wm.Body)
	default:
		handlerErr = fmt.Errorf("unknown message ID: %x", wm.Type)
		app.dropMalformedPeer(msg.Peer, msg.Payload, handlerErr)
		return nil
	}

	if handlerErr != nil {
		// A dead peer surfaces as net.ErrClosed/ErrSendQueueFull; the transport
		// is already tearing it down and the event noise is not useful to the UI.
		if errors.Is(handlerErr, net.ErrClosed) || errors.Is(handlerErr, p2p.ErrSendQueueFull) {
			return nil
		}
		s := app.session(wm.Hash)
		infoHash, fileName := fileInfo(s)
		app.emit(Event{
			Type:     Error,
			InfoHash: infoHash,
			FileName: fileName,
			PeerAddr: peerAddrString(msg.Peer),
			Err:      handlerErr,
		})
	}
	return handlerErr
}

func (app *FileShareApp) dropMalformedPeer(peer p2p.Peer, payload []byte, reason error) {
	addr := peerAddrString(peer)
	n := len(payload)
	if n > 8 {
		n = 8
	}
	app.logf("file share app: dropping peer %s: %v (len=%d first8=%x)", addr, reason, len(payload), payload[:n])
	app.emit(Event{Type: Error, PeerAddr: addr, Err: reason})
	if peer != nil {
		_ = peer.Close()
	}
}

// OnPeerConnect tells the peer about everything we can serve, then asks for
// the blueprints of files we want but do not have yet.
func (app *FileShareApp) OnPeerConnect(peer p2p.Peer) error {
	app.emit(Event{Type: PeerConnected, PeerAddr: peerAddrString(peer)})

	var firstErr error
	for _, s := range app.allSessions() {
		var err error
		if app.canServe(s) {
			err = app.sendBlueprint(peer, s)
		} else {
			err = app.sendBitfield(peer, s)
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	for _, hash := range app.wantedHashes() {
		if app.session(hash) != nil {
			continue
		}
		if err := app.RequestBlueprint(peer, hash); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// OnPeerDisconnect removes the peer from every session it participated in.
func (app *FileShareApp) OnPeerDisconnect(addr net.Addr) {
	if addr == nil {
		return
	}

	for _, s := range app.allSessions() {
		s.State.RemovePeer(addr)
	}

	app.mu.Lock()
	for k := range app.pendingBlueprint {
		if k.Addr == addr.String() {
			delete(app.pendingBlueprint, k)
		}
	}
	app.mu.Unlock()

	app.disconnectHookMu.RLock()
	hook := app.disconnectHook
	app.disconnectHookMu.RUnlock()
	if hook != nil {
		hook(addr)
	}

	app.emit(Event{Type: PeerDisconnected, PeerAddr: addr.String()})
}

func (app *FileShareApp) StartRequestEngine() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	var cursor uint64
	for {
		select {
		case <-app.stopCh:
			return
		case <-ticker.C:
		}

		sessions := app.allSessions()
		if len(sessions) == 0 {
			continue
		}
		for _, s := range sessions {
			s.State.SweepTimeouts(5 * time.Second)
		}

		// One request per tick, round-robin, so adding files does not
		// multiply the load we put on a peer.
		for i := range sessions {
			idx := (cursor + uint64(i)) % uint64(len(sessions))
			s := sessions[idx]
			if app.canServe(s) {
				continue
			}
			if app.requestOneChunk(s) {
				cursor = idx + 1
				break
			}
		}
	}
}

func (app *FileShareApp) requestOneChunk(s *FileSession) bool {
	total := s.totalChunks()
	if total == 0 {
		return false
	}

	index, peerAddr, found := s.State.FindNextRequest(total)
	if !found || peerAddr == nil {
		return false
	}
	peer, ok := app.swarm.GetPeer(peerAddr)
	if !ok {
		return false
	}

	s.State.MarkInFlight(index, peerAddr)
	payload, err := makePayload(MsgRequest, s.InfoHash, indexBody(index))
	if err != nil {
		s.State.ClearInFlight(index)
		return false
	}
	if err := peer.Send(payload); err != nil {
		s.State.ClearInFlight(index)
		return false
	}
	return true
}
