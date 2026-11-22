package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"

	"github.com/cyxabima/minimal-p2p-library-in-go/p2p"
)

// handleBitfield processes a peer's state dump for one file.
func (app *FileShareApp) handleBitfield(peer p2p.Peer, hash string, data []byte) error {
	s := app.session(hash)
	if s == nil {
		return nil // we have no session for that file yet
	}

	totalChunks := s.totalChunks()
	want := (totalChunks + 7) / 8
	if uint32(len(data)) != want {
		return fmt.Errorf("invalid bitfield length for %s: got %d bytes, want %d", hash, len(data), want)
	}

	peerBf := &Bitfield{data: append([]byte(nil), data...)}
	s.State.SetPeerBitfields(peer.RemoteAddr(), peerBf)

	if !s.State.HasSentBitfield(peer.RemoteAddr()) {
		return app.sendBitfield(peer, s)
	}
	return nil
}

// handleHave updates one bit in one file's peer state.
func (app *FileShareApp) handleHave(peer p2p.Peer, hash string, data []byte) error {
	if len(data) < 4 {
		return fmt.Errorf("invalid MsgHave payload")
	}
	chunkIndex := binary.BigEndian.Uint32(data)

	s := app.session(hash)
	if s == nil {
		return nil
	}
	s.State.UpdatePeerBitfield(peer.RemoteAddr(), chunkIndex)
	return nil
}

// handleRequest serves one chunk of the requested file.
func (app *FileShareApp) handleRequest(peer p2p.Peer, hash string, data []byte) error {
	if len(data) < 4 {
		return fmt.Errorf("invalid MsgRequest payload")
	}
	chunkIndex := binary.BigEndian.Uint32(data)

	s := app.session(hash)
	if s == nil || !s.State.MyBitfield.Has(chunkIndex) {
		return nil
	}

	chunkData, err := s.Disk.ReadChunk(chunkIndex)
	if err != nil {
		return fmt.Errorf("disk read failed: %v", err)
	}

	body := make([]byte, 4+len(chunkData))
	binary.BigEndian.PutUint32(body, chunkIndex)
	copy(body[4:], chunkData)

	payload, err := makePayload(MsgPiece, hash, body)
	if err != nil {
		return err
	}
	if err := peer.Send(payload); err != nil {
		return err
	}

	app.emit(Event{
		Type:       PieceServed,
		InfoHash:   hash,
		FileName:   s.FileName,
		PeerAddr:   peerAddrString(peer),
		ChunkIndex: chunkIndex,
	})
	return nil
}

// handlePiece verifies and stores one chunk of the addressed file.
func (app *FileShareApp) handlePiece(peer p2p.Peer, hash string, data []byte) error {
	if len(data) < 4 {
		return fmt.Errorf("invalid MsgPiece payload")
	}
	chunkIndex := binary.BigEndian.Uint32(data[:4])
	rawData := data[4:]

	s := app.session(hash)
	if s == nil {
		return nil
	}

	if !s.Verifier.Verify(chunkIndex, rawData) {
		s.State.ClearInFlight(chunkIndex)
		_ = peer.Close() // disconnect the bad actor
		return fmt.Errorf("chunk %d of %s failed SHA-256 verification", chunkIndex, hash)
	}

	if err := s.Disk.WriteChunk(chunkIndex, rawData); err != nil {
		s.State.ClearInFlight(chunkIndex)
		return fmt.Errorf("disk write failed: %v", err)
	}

	s.State.MyBitfield.Set(chunkIndex)
	s.State.ClearInFlight(chunkIndex)

	done, total := s.progress()
	app.emit(Event{
		Type:        ChunkDownloaded,
		InfoHash:    hash,
		FileName:    s.FileName,
		PeerAddr:    peerAddrString(peer),
		ChunkIndex:  chunkIndex,
		ChunksDone:  done,
		ChunksTotal: total,
	})

	// Completion is one-shot per session, not per duplicate piece.
	app.mu.Lock()
	complete := total > 0 && done >= total && !s.Complete
	if complete {
		s.Complete = true
	}
	app.mu.Unlock()
	if complete {
		app.emit(Event{
			Type:        DownloadComplete,
			InfoHash:    hash,
			FileName:    s.FileName,
			ChunksDone:  done,
			ChunksTotal: total,
		})
	}

	payload, err := makePayload(MsgHave, hash, indexBody(chunkIndex))
	if err != nil {
		return err
	}
	app.swarm.Broadcast(payload)
	return nil
}

// RequestBlueprint asks one peer for a specific file's chunk-hash list.
//
// It must only SEND. peer.Receive() would make us a second reader on the same
// socket as the transport read loop, and the two readers would split frames.
func (app *FileShareApp) RequestBlueprint(peer p2p.Peer, hash string) error {
	if _, err := decodeInfoHash(hash); err != nil {
		return err
	}
	if peer == nil || peer.RemoteAddr() == nil {
		return fmt.Errorf("no peer to request blueprint from")
	}

	key := blueprintRequestKey{Addr: peer.RemoteAddr().String(), Hash: hash}
	app.mu.Lock()
	if requestedAt, ok := app.pendingBlueprint[key]; ok && time.Since(requestedAt) <= blueprintRequestTTL {
		app.mu.Unlock()
		return nil
	}
	app.pendingBlueprint[key] = time.Now()
	app.mu.Unlock()

	payload, err := makePayload(MsgGetBlueprint, hash, nil)
	if err != nil {
		return err
	}
	return peer.Send(payload)
}

// handleGetBlueprint replies with the blueprint of the requested file only.
func (app *FileShareApp) handleGetBlueprint(peer p2p.Peer, hash string) error {
	s := app.session(hash)
	if s == nil || !app.canServe(s) {
		return nil // we cannot serve a file we do not fully have
	}
	return app.sendBlueprint(peer, s)
}

// handleBlueprint installs a leecher session from a peer's blueprint.
func (app *FileShareApp) handleBlueprint(peer p2p.Peer, hash string, rawJSON []byte) error {
	if len(rawJSON) == 0 || len(rawJSON)+wireHeaderLen > int(p2p.DefaultMaxMessageSize) {
		return fmt.Errorf("invalid MsgBlueprint payload size: %d", len(rawJSON))
	}

	var b Blueprint
	if err := json.Unmarshal(rawJSON, &b); err != nil {
		return fmt.Errorf("decode blueprint: %w", err)
	}
	if err := ValidateBlueprint(&b); err != nil {
		return err
	}
	if b.InfoHash != hash {
		return fmt.Errorf("blueprint hash mismatch: got %s, want %s", b.InfoHash, hash)
	}

	// The seeder can push this blueprint on connect at the same moment our
	// explicit request is answered. We already have the file; just refresh
	// the peer's view of our bits instead of treating the duplicate as an
	// error (or replacing a live session).
	if existing := app.session(hash); existing != nil {
		return app.sendBitfield(peer, existing)
	}

	addr := peer.RemoteAddr()
	if addr == nil {
		return fmt.Errorf("blueprint from a peer with no address")
	}
	if !app.pendingRequest(blueprintRequestKey{Addr: addr.String(), Hash: hash}) {
		app.logf("file share app: ignoring unsolicited blueprint %s from %s", shortHash(hash), addr)
		return nil
	}

	path, err := app.downloadPath(&b)
	if err != nil {
		return err
	}
	disk, err := NewDiskManger(path, b.FileSize, b.ChunkSize)
	if err != nil {
		return err
	}
	if err := SaveBlueprint(app.storageDir, &b); err != nil {
		_ = disk.Close()
		return err
	}
	s, err := app.installSession(&b, disk, false, addr.String())
	if err != nil {
		_ = disk.Close()
		return err
	}

	app.logf("file share app: loaded blueprint %s (%s, %d bytes, %d chunks) from %s",
		b.InfoHash, b.FileName, b.FileSize, len(b.Hashes), addr)
	return app.sendBitfield(peer, s)
}

func (app *FileShareApp) sendBitfield(peer p2p.Peer, s *FileSession) error {
	bfBytes := s.State.MyBitfield.Bytes()
	payload, err := makePayload(MsgBitfield, s.InfoHash, bfBytes)
	if err != nil {
		return err
	}
	s.State.MarkBitfieldSent(peer.RemoteAddr())
	return peer.Send(payload)
}

func (app *FileShareApp) sendBlueprint(peer p2p.Peer, s *FileSession) error {
	encoded, err := json.Marshal(s.Blueprint)
	if err != nil {
		return fmt.Errorf("encode blueprint: %w", err)
	}
	if len(encoded)+wireHeaderLen > int(p2p.DefaultMaxMessageSize) {
		return fmt.Errorf("blueprint too large to send: %d bytes", len(encoded))
	}

	payload, err := makePayload(MsgBlueprint, s.InfoHash, encoded)
	if err != nil {
		return err
	}
	if err := peer.Send(payload); err != nil {
		return err
	}
	return app.sendBitfield(peer, s)
}
