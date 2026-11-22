package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultListenAddr = ":3000"
	defaultChunkSize  = 256 * 1024

	redialInterval = 2 * time.Second
	retryCooldown  = 10 * time.Second
)

// stringList lets a flag be passed more than once. It is used for --peer,
// --seed and --infohash.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	if v = strings.TrimSpace(v); v != "" {
		*s = append(*s, v)
	}
	return nil
}

// addrList keeps the existing name used by the CLI tests.
type addrList = stringList

// dialTracker stops us from dialing the same address repeatedly while a
// previous attempt is still in progress or just failed.
type dialTracker struct {
	mu        sync.Mutex
	lastTry   map[string]time.Time
	connected map[string]bool
}

func newDialTracker() *dialTracker {
	return &dialTracker{
		lastTry:   make(map[string]time.Time),
		connected: make(map[string]bool),
	}
}

func (t *dialTracker) try(addr string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.connected[addr] {
		return false
	}
	if last, ok := t.lastTry[addr]; ok && time.Since(last) < retryCooldown {
		return false
	}
	t.lastTry[addr] = time.Now()
	return true
}

// tryManual ignores the discovery cooldown: a manually supplied peer is
// retried every redialInterval until it comes up.
func (t *dialTracker) tryManual(addr string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.connected[addr] {
		return false
	}
	t.lastTry[addr] = time.Now()
	return true
}

func (t *dialTracker) markConnected(addr string) {
	t.mu.Lock()
	t.connected[addr] = true
	t.mu.Unlock()
}

func (t *dialTracker) clear(addr string) {
	host, _, err := net.SplitHostPort(addr)
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.connected, addr)
	delete(t.lastTry, addr)
	if err != nil || host == "" {
		return
	}
	for k := range t.connected {
		if h, _, e := net.SplitHostPort(k); e == nil && h == host {
			delete(t.connected, k)
		}
	}
	for k := range t.lastTry {
		if h, _, e := net.SplitHostPort(k); e == nil && h == host {
			delete(t.lastTry, k)
		}
	}
}

func main() {
	var seedPaths stringList
	fetch := flag.Bool("fetch", false, "download files from peers (can be combined with --seed)")
	var blueprintRefs stringList
	var wantHashes stringList
	tui := flag.Bool("tui", false, "launch the interactive TUI (default when no mode is given)")
	listen := flag.String("listen", defaultListenAddr, "TCP listen address (host:port)")
	storage := flag.String("storage", defaultStorageDir, "directory for blueprints and downloads")
	chunkSize := flag.Uint("chunk-size", defaultChunkSize, "chunk size in bytes")
	useDiscovery := flag.Bool("discovery", true, "enable UDP LAN discovery")
	var peers addrList
	flag.Var(&peers, "peer", "peer address host:port (repeatable)")
	flag.Var(&seedPaths, "seed", "path to an existing file to seed (repeatable)")
	flag.Var(&blueprintRefs, "blueprint", "start a download from a local blueprint: hash, prefix, or .json path (repeatable)")
	flag.Var(&wantHashes, "infohash", "only fetch these info hashes (repeatable; default: all discovered)")
	flag.Parse()

	headless := len(seedPaths) > 0 || *fetch || len(blueprintRefs) > 0
	if !*tui && !headless && !stdinIsTTY() {
		log.Fatal("choose --seed <file>, --fetch, --blueprint <hash>, or --tui")
	}
	if *chunkSize == 0 || *chunkSize > uint(MaxChunkSize) {
		log.Fatalf("chunk size must be between 1 and %d bytes", MaxChunkSize)
	}

	opts := runtimeOpts{
		Listen:       *listen,
		Storage:      *storage,
		ChunkSize:    uint32(*chunkSize),
		SeedPaths:    seedPaths,
		Fetch:        *fetch,
		Blueprints:   blueprintRefs,
		WantHashes:   wantHashes,
		ManualPeers:  peers,
		UseDiscovery: *useDiscovery,
		AutoFetch:    !*tui,
	}

	if *tui || !headless {
		logger := newTUILogger(tuiLogLimit)
		opts.Logger = logger
		rt, err := newRuntime(opts)
		if err != nil {
			log.Fatal(err)
		}
		feed := startEventFeed(rt.App, tuiEventLimit)
		if err := runTUI(rt, feed, logger); err != nil {
			log.Printf("TUI: %v", err)
		}
		feed.Stop()
		rt.Shutdown()
		return
	}

	rt, err := newRuntime(opts)
	if err != nil {
		log.Fatal(err)
	}
	go logAppEvents(rt.ctx, rt.App)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	rt.logf("shutting down")
	rt.Shutdown()
}

// stdinIsTTY keeps the old "choose a mode" error for scripts and CI. Only an
// interactive terminal gets the no-flags TUI default.
func stdinIsTTY() bool {
	info, err := os.Stdin.Stat()
	return err == nil && (info.Mode()&os.ModeCharDevice) != 0
}

// connectLoop keeps trying one manually supplied peer until it connects or
// the process is interrupted. A failed first attempt is normal, so retrying is
// friendlier than making the user restart us.
func connectLoop(ctx context.Context, app *FileShareApp, tracker *dialTracker, addr string, logf func(string, ...any)) {
	for {
		if tracker.tryManual(addr) {
			if err := app.swarm.Dial(addr); err != nil {
				logf("dial %s: %v (retrying)", addr, err)
			} else {
				tracker.markConnected(addr)
				logf("connected to peer %s", addr)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(redialInterval):
		}
	}
}

// discoverLoop turns announced addresses into outbound connections.
func discoverLoop(ctx context.Context, app *FileShareApp, d *UDPDiscovery, tracker *dialTracker, selfAddr string, logf func(string, ...any)) {
	for {
		select {
		case addr, ok := <-d.Discover():
			if !ok {
				return
			}
			if addr == "" || addr == selfAddr || !tracker.try(addr) {
				continue
			}

			go func(a string) {
				if err := app.swarm.Dial(a); err != nil {
					logf("discovered peer %s: %v", a, err)
					return
				}
				tracker.markConnected(a)
				logf("connected to discovered peer %s", a)
			}(addr)

		case <-ctx.Done():
			return
		}
	}
}

// refreshStubs keeps the announced file list in sync with the app's sessions
// as files are added or downloads finish.
func refreshStubs(ctx context.Context, app *FileShareApp, d *UDPDiscovery) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			d.SetFiles(app.Stubs())
		case <-ctx.Done():
			return
		}
	}
}

// fetchLoop turns discovered file stubs into explicit Fetch requests. The TUI
// leaves this off and drives Fetch itself.
func fetchLoop(ctx context.Context, app *FileShareApp, d *UDPDiscovery, filter map[string]bool, logf func(string, ...any)) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	seen := make(map[string]bool)
	for {
		select {
		case <-ticker.C:
			for _, cluster := range d.Clusters() {
				if cluster.InfoHash == "" || len(cluster.Peers) == 0 {
					continue
				}
				if len(filter) > 0 && !filter[strings.ToLower(cluster.InfoHash)] {
					continue
				}
				if seen[cluster.InfoHash] {
					continue
				}
				if _, ok := app.Session(cluster.InfoHash); ok {
					continue
				}
				seen[cluster.InfoHash] = true
				if err := app.Fetch(cluster.InfoHash); err != nil {
					logf("fetch %s: %v", shortHash(cluster.InfoHash), err)
				}
			}
		case <-ctx.Done():
			return
		}
	}
}

// logAppEvents is the CLI's progress display. A TUI consumes the same events
// directly instead.
func logAppEvents(ctx context.Context, app *FileShareApp) {
	for {
		select {
		case e, ok := <-app.Events():
			if !ok {
				return
			}
			switch e.Type {
			case DownloadComplete:
				out := filepath.Join(app.storageDir, "downloads", shortHash(e.InfoHash), e.FileName)
				log.Printf("download complete: %s -> %s", e.FileName, out)
				log.Printf("now seeding %s to the LAN", shortHash(e.InfoHash))
			case Error:
				log.Printf("error: %v", e.Err)
			}
		case <-ctx.Done():
			return
		}
	}
}
