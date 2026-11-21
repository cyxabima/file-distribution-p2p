package main

import (
	"context"
	"flag"
	"log"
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

func main() {
	var seedPaths stringList
	fetch := flag.Bool("fetch", false, "download files from peers (can be combined with --seed)")
	var wantHashes stringList
	listen := flag.String("listen", defaultListenAddr, "TCP listen address (host:port)")
	storage := flag.String("storage", defaultStorageDir, "directory for blueprints and downloads")
	chunkSize := flag.Uint("chunk-size", defaultChunkSize, "chunk size in bytes")
	useDiscovery := flag.Bool("discovery", true, "enable UDP LAN discovery")
	var peers addrList
	flag.Var(&peers, "peer", "peer address host:port (repeatable)")
	flag.Var(&seedPaths, "seed", "path to an existing file to seed (repeatable)")
	flag.Var(&wantHashes, "infohash", "only fetch these info hashes (repeatable; default: all discovered)")
	flag.Parse()

	if len(seedPaths) == 0 && !*fetch {
		log.Fatal("choose --seed <file> or --fetch")
	}
	if *chunkSize == 0 || *chunkSize > uint(MaxChunkSize) {
		log.Fatalf("chunk size must be between 1 and %d bytes", MaxChunkSize)
	}

	// One logger for the whole process; a TUI can replace this with a discard
	// or file logger before doing anything else.
	logger := loggerOr(nil)

	app, err := NewFileShareApp(*listen, *storage)
	if err != nil {
		log.Fatal(err)
	}
	app.SetLogger(logger)

	for _, path := range seedPaths {
		b, err := app.LoadSeedFile(path, uint32(*chunkSize))
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("seeding %s (%d bytes, %d chunks), info hash %s",
			b.FileName, b.FileSize, len(b.Hashes), b.InfoHash)
	}
	if *fetch {
		log.Printf("fetching; waiting for blueprints from peers")
	}

	app.Start()

	// An explicit --infohash is requested up front so it also works with
	// --discovery=false: a seeder ignores unsolicited blueprints, but an
	// explicit Fetch is always honoured on connect.
	filter := make(map[string]bool)
	for _, h := range wantHashes {
		h = strings.ToLower(strings.TrimSpace(h))
		filter[h] = true
		if err := app.Fetch(h); err != nil {
			log.Fatalf("invalid --infohash %q: %v", h, err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tracker := newDialTracker()
	for _, addr := range peers {
		go connectLoop(ctx, app, tracker, addr)
	}

	var discovery *UDPDiscovery
	if *useDiscovery {
		announceAddr := dialableAddr(*listen, nil)
		discovery = NewUDPDiscovery(announceAddr, 3*time.Second)
		discovery.SetLogger(logger)
		discovery.SetFiles(app.Stubs())

		if err := discovery.Start(); err != nil {
			log.Printf("UDP discovery unavailable: %v (use --peer to connect manually)", err)
			discovery = nil
		} else {
			log.Printf("discovery listening on %s, announcing %s", MulticastGroup, announceAddr)
			go discoverLoop(ctx, app, discovery, tracker, announceAddr)
			go refreshStubs(ctx, app, discovery)
		}
	}

	if *fetch && discovery != nil {
		go fetchLoop(ctx, app, discovery, filter)
	}
	go logAppEvents(ctx, app)

	<-ctx.Done()
	log.Println("shutting down")

	if discovery != nil {
		discovery.Stop()
		discovery.Wait()
	}
	if err := app.Stop(); err != nil {
		log.Printf("stop app: %v", err)
	}
	app.Wait()
}

// connectLoop keeps trying one manually supplied peer until it connects or
// the process is interrupted. A failed first attempt is normal, so retrying is
// friendlier than making the user restart us.
func connectLoop(ctx context.Context, app *FileShareApp, tracker *dialTracker, addr string) {
	for {
		if tracker.tryManual(addr) {
			if err := app.swarm.Dial(addr); err != nil {
				log.Printf("dial %s: %v (retrying)", addr, err)
			} else {
				tracker.markConnected(addr)
				log.Printf("connected to peer %s", addr)
				return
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
func discoverLoop(ctx context.Context, app *FileShareApp, d *UDPDiscovery, tracker *dialTracker, selfAddr string) {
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
					log.Printf("discovered peer %s: %v", a, err)
					return
				}
				tracker.markConnected(a)
				log.Printf("connected to discovered peer %s", a)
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

// fetchLoop turns discovered file stubs into explicit Fetch requests. The app
// also pushes blueprints on connect, so this mainly helps when a leecher joins
// a peer it did not connect to directly.
func fetchLoop(ctx context.Context, app *FileShareApp, d *UDPDiscovery, filter map[string]bool) {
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
					log.Printf("fetch %s: %v", shortHash(cluster.InfoHash), err)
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
