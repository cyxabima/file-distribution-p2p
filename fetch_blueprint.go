package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// localBlueprints returns the info hashes of blueprint manifests in storage.
// A manifest is named <64-char-infohash>.json, so the filename itself is the
// identity a user can copy from one machine to another.
func (app *FileShareApp) localBlueprints() []string {
	entries, err := os.ReadDir(app.storageDir)
	if err != nil {
		return nil
	}

	var out []string
	for _, e := range entries {
		if e.IsDir() || !strings.EqualFold(filepath.Ext(e.Name()), ".json") {
			continue
		}
		hash := strings.TrimSuffix(e.Name(), filepath.Ext(e.Name()))
		if _, err := decodeInfoHash(hash); err != nil {
			continue
		}
		out = append(out, strings.ToLower(hash))
	}
	sort.Strings(out)
	return out
}

// FetchFromBlueprint starts a leecher session from a local .json manifest.
// ref may be a full info hash, a unique prefix of a local blueprint filename,
// or an explicit path to a blueprint file. The file data itself still comes
// from peers; a blueprint is only a manifest.
func (app *FileShareApp) FetchFromBlueprint(ref string) error {
	value := strings.TrimSpace(strings.Trim(ref, "\"'"))
	if value == "" {
		return fmt.Errorf("empty blueprint reference")
	}

	var b *Blueprint
	if strings.ContainsAny(value, `/\`) || strings.EqualFold(filepath.Ext(value), ".json") {
		var err error
		b, err = LoadBlueprintFile(value)
		if err != nil {
			return fmt.Errorf("load blueprint %q: %w", value, err)
		}
	} else {
		hash, err := app.resolveLocalBlueprint(value)
		if err != nil {
			return err
		}
		b, err = LoadBlueprint(app.storageDir, hash)
		if err != nil {
			return fmt.Errorf("load blueprint %s: %w", shortHash(hash), err)
		}
	}

	if app.session(b.InfoHash) != nil {
		return nil // idempotent, same as Fetch on an installed session
	}

	path, err := app.downloadPath(b)
	if err != nil {
		return err
	}
	disk, err := NewDiskManger(path, b.FileSize, b.ChunkSize)
	if err != nil {
		return err
	}
	s, err := app.installSession(b, disk, false, "")
	if err != nil {
		_ = disk.Close()
		return err
	}

	// OnPeerConnect announces sessions to peers that connect later. Peers that
	// are already connected need their bitfield sent now (handleBlueprint does
	// the same for peer-supplied manifests).
	var firstErr error
	for _, peer := range app.swarm.Peers() {
		if err := app.sendBitfield(peer, s); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (app *FileShareApp) resolveLocalBlueprint(ref string) (string, error) {
	hash := strings.ToLower(ref)
	if _, err := decodeInfoHash(hash); err == nil {
		return hash, nil
	}
	if !isHexPrefix(hash) {
		return "", fmt.Errorf("blueprint must be a hash, a hash prefix, or a .json path")
	}

	var matches []string
	for _, h := range app.localBlueprints() {
		if strings.HasPrefix(h, hash) {
			matches = append(matches, h)
		}
	}
	switch len(matches) {
	case 0:
		return "", fmt.Errorf("no local blueprint matches %q (storage: %s)", hash, app.storageDir)
	case 1:
		return matches[0], nil
	default:
		return "", fmt.Errorf("ambiguous blueprint prefix %q: %d files match", hash, len(matches))
	}
}
