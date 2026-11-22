package main

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// runtimeOpts is the shared configuration for both the headless CLI and the
// TUI. AutoFetch and the logger are the only mode-specific parts.
type runtimeOpts struct {
	Listen       string
	Storage      string
	ChunkSize    uint32
	SeedPaths    []string
	Fetch        bool
	Blueprints   []string
	WantHashes   []string
	ManualPeers  []string
	UseDiscovery bool
	AutoFetch    bool
	Logger       Logger
}

// appRuntime owns the app, discovery and all background loops. Both frontends
// drive the same object, so lifecycle and shutdown behave identically.
type appRuntime struct {
	App          *FileShareApp
	Discovery    *UDPDiscovery
	DiscoveryErr error // set when the multicast group could not be joined
	Tracker      *dialTracker
	Opts         runtimeOpts
	Filter       map[string]bool

	mu     sync.Mutex
	manual map[string]bool

	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	stopOnce sync.Once
}

func newRuntime(opts runtimeOpts) (*appRuntime, error) {
	if opts.Logger == nil {
		opts.Logger = loggerOr(nil)
	}

	app, err := NewFileShareApp(opts.Listen, opts.Storage)
	if err != nil {
		return nil, err
	}
	app.SetLogger(opts.Logger)

	for _, path := range opts.SeedPaths {
		b, err := app.LoadSeedFile(path, opts.ChunkSize)
		if err != nil {
			return nil, fmt.Errorf("seed %s: %w", path, err)
		}
		opts.Logger.Printf("seeding %s (%d bytes, %d chunks), info hash %s",
			b.FileName, b.FileSize, len(b.Hashes), b.InfoHash)
	}
	if opts.Fetch {
		opts.Logger.Printf("fetching; waiting for blueprints from peers")
	}
	app.Start()

	ctx, cancel := context.WithCancel(context.Background())
	rt := &appRuntime{
		App:     app,
		Tracker: newDialTracker(),
		Opts:    opts,
		Filter:  make(map[string]bool),
		manual:  make(map[string]bool),
		ctx:     ctx,
		cancel:  cancel,
	}
	app.SetDisconnectHook(func(addr net.Addr) {
		if addr != nil {
			rt.Tracker.clear(addr.String())
		}
	})

	// Local blueprints install leecher sessions without waiting for a peer to
	// push the manifest. They stay useful with --discovery=false too.
	for _, ref := range opts.Blueprints {
		if err := app.FetchFromBlueprint(ref); err != nil {
			rt.Shutdown()
			return nil, fmt.Errorf("blueprint %q: %w", ref, err)
		}
		opts.Logger.Printf("loaded local blueprint %s", ref)
	}

	// Explicit hashes are requested up front. This is what makes fetching work
	// with --discovery=false: a seeder ignores unsolicited blueprints, but an
	// explicit Fetch is always honoured on connect.
	for _, h := range opts.WantHashes {
		h = strings.ToLower(strings.TrimSpace(h))
		rt.Filter[h] = true
		if err := app.Fetch(h); err != nil {
			rt.Shutdown()
			return nil, fmt.Errorf("invalid info hash %q: %w", h, err)
		}
	}

	for _, addr := range opts.ManualPeers {
		rt.AddManualPeer(addr)
	}

	if opts.UseDiscovery {
		announceAddr := dialableAddr(opts.Listen, nil)
		d := NewUDPDiscovery(announceAddr, 3*time.Second)
		d.SetLogger(opts.Logger)
		d.SetFiles(app.Stubs())

		if err := d.Start(); err != nil {
			rt.DiscoveryErr = err
			opts.Logger.Printf("UDP discovery unavailable: %v (use --peer to connect manually)", err)
		} else {
			rt.Discovery = d
			opts.Logger.Printf("discovery listening on %s, announcing %s", MulticastGroup, announceAddr)
			rt.goLoop(func(ctx context.Context) { discoverLoop(ctx, app, d, rt.Tracker, announceAddr, rt.logf) })
			rt.goLoop(func(ctx context.Context) { refreshStubs(ctx, app, d) })
			if opts.Fetch && opts.AutoFetch {
				rt.goLoop(func(ctx context.Context) { fetchLoop(ctx, app, d, rt.Filter, rt.logf) })
			}
		}
	}

	return rt, nil
}

func (rt *appRuntime) goLoop(fn func(context.Context)) {
	rt.wg.Add(1)
	go func() {
		defer rt.wg.Done()
		fn(rt.ctx)
	}()
}

// AddManualPeer starts a persistent reconnect loop for a user-supplied peer.
// It is safe to call multiple times for the same address.
func (rt *appRuntime) AddManualPeer(addr string) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return
	}

	rt.mu.Lock()
	if rt.manual[addr] {
		rt.mu.Unlock()
		return
	}
	rt.manual[addr] = true
	rt.mu.Unlock()

	rt.goLoop(func(ctx context.Context) {
		connectLoop(ctx, rt.App, rt.Tracker, addr, rt.logf)
	})
}

func (rt *appRuntime) logf(format string, args ...any) {
	rt.Opts.Logger.Printf(format, args...)
}

// storagePath is the absolute directory blueprints and downloads live in.
func (rt *appRuntime) storagePath() string {
	p, err := filepath.Abs(rt.Opts.Storage)
	if err != nil {
		return rt.Opts.Storage
	}
	return p
}

// Shutdown is idempotent and safe to call from any goroutine. It joins every
// runtime-owned goroutine before returning so a TUI can restore the terminal
// knowing nothing is still writing diagnostics.
func (rt *appRuntime) Shutdown() {
	rt.stopOnce.Do(func() {
		rt.cancel()
		if rt.Discovery != nil {
			rt.Discovery.Stop()
			rt.Discovery.Wait()
		}
		_ = rt.App.Stop()
		rt.App.Wait()
		rt.wg.Wait()
	})
}
