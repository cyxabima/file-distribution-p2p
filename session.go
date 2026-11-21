package main

import (
	"fmt"
	"sort"
	"time"
)

// blueprintRequestKey tracks who we asked for which file. A peer can serve
// several files at once, so the address alone is no longer enough.
type blueprintRequestKey struct {
	Addr string
	Hash string
}

// FileSession is one shared file. Every field except Seed/Complete is either
// immutable after creation or internally synchronized, so handlers can use a
// session pointer without holding app.mu for the whole operation.
type FileSession struct {
	InfoHash  string
	FileName  string
	Blueprint *Blueprint
	State     *ApplicationState
	Disk      *DiskManger
	Verifier  *DataVerifier
	Seed      bool // we own every chunk
	Complete  bool // every chunk verified on disk
}

func (s *FileSession) totalChunks() uint32 {
	if s == nil || s.Verifier == nil {
		return 0
	}
	return uint32(len(s.Verifier.expectedHashes))
}

func (s *FileSession) progress() (done, total uint32) {
	total = s.totalChunks()
	if s != nil && s.State != nil {
		done = s.State.MyBitfield.Count()
	}
	return done, total
}

// SessionView is a UI-friendly snapshot; it exposes no locks or disk handles.
type SessionView struct {
	InfoHash    string
	FileName    string
	FileSize    int64
	Role        string // "seeding", "downloading" or "complete"
	ChunksDone  uint32
	ChunksTotal uint32
	BytesDone   int64
	Peers       int
}

func shortHash(hash string) string {
	if len(hash) <= 12 {
		return hash
	}
	return hash[:12]
}

func (app *FileShareApp) session(hash string) *FileSession {
	app.mu.RLock()
	defer app.mu.RUnlock()
	return app.sessions[hash]
}

// canServe reports whether every chunk of s is available locally. Complete is
// mutated by chunk handlers, so readers must go through the app lock.
func (app *FileShareApp) canServe(s *FileSession) bool {
	app.mu.RLock()
	defer app.mu.RUnlock()
	return s.Seed || s.Complete
}

// allSessions returns a sorted snapshot so iteration order is deterministic.
func (app *FileShareApp) allSessions() []*FileSession {
	app.mu.RLock()
	defer app.mu.RUnlock()

	out := make([]*FileSession, 0, len(app.sessions))
	for _, s := range app.sessions {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].InfoHash < out[j].InfoHash })
	return out
}

// installSession validates a blueprint and installs its session. It is
// idempotent: several peers can push the same blueprint on connect, and
// replacing a live session would close its disk while chunks are arriving.
// The caller owns disk on error; on success installSession keeps it or closes
// it itself when the blueprint is a duplicate.
func (app *FileShareApp) installSession(b *Blueprint, disk *DiskManger, haveAll bool, from string) (*FileSession, error) {
	if err := ValidateBlueprint(b); err != nil {
		return nil, err
	}

	app.mu.Lock()
	if existing, ok := app.sessions[b.InfoHash]; ok {
		app.mu.Unlock()
		_ = disk.Close()
		return existing, nil
	}

	total := uint32((b.FileSize + int64(b.ChunkSize) - 1) / int64(b.ChunkSize))
	state := NewApplicationState(total)
	if haveAll {
		for i := uint32(0); i < total; i++ {
			state.MyBitfield.Set(i)
		}
	}

	s := &FileSession{
		InfoHash:  b.InfoHash,
		FileName:  b.FileName,
		Blueprint: b,
		State:     state,
		Disk:      disk,
		Verifier:  NewDataVerifier(b.Hashes),
		Seed:      haveAll,
		Complete:  haveAll,
	}

	app.sessions[b.InfoHash] = s
	delete(app.wants, b.InfoHash)
	app.mu.Unlock()

	app.emit(Event{
		Type:        BlueprintLoaded,
		InfoHash:    b.InfoHash,
		FileName:    b.FileName,
		PeerAddr:    from,
		ChunksTotal: total,
	})
	return s, nil
}

// RemoveSession stops sharing one file and closes its disk. Other sessions are
// untouched.
func (app *FileShareApp) RemoveSession(infoHash string) error {
	app.mu.Lock()
	s, ok := app.sessions[infoHash]
	if ok {
		delete(app.sessions, infoHash)
	}
	for k := range app.pendingBlueprint {
		if k.Hash == infoHash {
			delete(app.pendingBlueprint, k)
		}
	}
	app.mu.Unlock()

	if !ok {
		return fmt.Errorf("session %s not found", infoHash)
	}
	return s.Disk.Close()
}

// Fetch asks connected peers for the blueprint of infoHash. If no peer is
// connected yet, the hash is remembered and requested on every new connection.
func (app *FileShareApp) Fetch(infoHash string) error {
	if _, err := decodeInfoHash(infoHash); err != nil {
		return err
	}

	app.mu.Lock()
	_, have := app.sessions[infoHash]
	if !have {
		app.wants[infoHash] = true
	}
	app.mu.Unlock()
	if have {
		return nil
	}

	var firstErr error
	for _, peer := range app.swarm.Peers() {
		if err := app.RequestBlueprint(peer, infoHash); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (app *FileShareApp) wantedHashes() []string {
	app.mu.RLock()
	defer app.mu.RUnlock()

	out := make([]string, 0, len(app.wants))
	for hash := range app.wants {
		out = append(out, hash)
	}
	sort.Strings(out)
	return out
}

// Stubs is the current file list for UDP announcements.
func (app *FileShareApp) Stubs() []FileStub {
	sessions := app.allSessions()
	out := make([]FileStub, 0, len(sessions))
	for _, s := range sessions {
		out = append(out, s.Blueprint.Stub())
	}
	return out
}

// Sessions and Session are the read-only views a UI renders.
func (app *FileShareApp) Sessions() []SessionView {
	sessions := app.allSessions()
	out := make([]SessionView, 0, len(sessions))
	for _, s := range sessions {
		out = append(out, app.sessionView(s))
	}
	return out
}

func (app *FileShareApp) Session(infoHash string) (SessionView, bool) {
	s := app.session(infoHash)
	if s == nil {
		return SessionView{}, false
	}
	return app.sessionView(s), true
}

func (app *FileShareApp) sessionView(s *FileSession) SessionView {
	done, total := s.progress()

	app.mu.RLock()
	seed, complete := s.Seed, s.Complete
	app.mu.RUnlock()

	role := "downloading"
	if seed {
		role = "seeding"
	} else if complete {
		role = "complete"
	}

	var size, bytesDone int64
	var peers int
	if s.Blueprint != nil {
		size = s.Blueprint.FileSize
		bytesDone = int64(done) * int64(s.Blueprint.ChunkSize)
		if bytesDone > size {
			bytesDone = size
		}
	}
	if s.State != nil {
		peers = s.State.PeerCount()
	}

	return SessionView{
		InfoHash:    s.InfoHash,
		FileName:    s.FileName,
		FileSize:    size,
		Role:        role,
		ChunksDone:  done,
		ChunksTotal: total,
		BytesDone:   bytesDone,
		Peers:       peers,
	}
}

// pendingRequest checks and consumes a blueprint request. Unsolicited
// blueprints are accepted only while we are not seeding anything, which keeps
// the old "connect and start downloading" behaviour for pure leechers.
func (app *FileShareApp) pendingRequest(key blueprintRequestKey) bool {
	app.mu.Lock()
	defer app.mu.Unlock()

	if requestedAt, ok := app.pendingBlueprint[key]; ok {
		delete(app.pendingBlueprint, key)
		if time.Since(requestedAt) <= blueprintRequestTTL {
			return true
		}
	}
	for _, s := range app.sessions {
		if s.Seed {
			return false
		}
	}
	return true
}
