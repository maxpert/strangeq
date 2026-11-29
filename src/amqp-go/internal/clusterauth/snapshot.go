package clusterauth

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

const snapshotVersion uint32 = 1

var (
	ErrSnapshotTooLarge = errors.New("clusterauth: snapshot exceeds size limit")
)

// SnapshotView is an immutable point-in-time view of all replicated auth state.
// Readers obtain a *SnapshotView via Machine.View() with a single atomic load
// and MUST NEVER mutate any map, slice, or record reachable from it.
type SnapshotView struct {
	Epoch         uint64
	Users         map[string]*UserRecord
	APIKeys       map[string]*APIKeyRecord
	APIKeysByHash map[string]*APIKeyRecord
}

func newEmptyView() *SnapshotView {
	return &SnapshotView{
		Epoch:         0,
		Users:         make(map[string]*UserRecord),
		APIKeys:       make(map[string]*APIKeyRecord),
		APIKeysByHash: make(map[string]*APIKeyRecord),
	}
}

type snapshotWire struct {
	Version uint32         `json:"version"`
	Epoch   uint64         `json:"epoch"`
	Users   []UserRecord   `json:"users"`
	APIKeys []APIKeyRecord `json:"api_keys"`
}

// encodeSnapshot deterministically serializes a SnapshotView by sorting users
// by Username and API keys by ID (and json.Marshal sorts map keys).
func encodeSnapshot(v *SnapshotView) ([]byte, error) {
	if v == nil {
		v = newEmptyView()
	}

	users := make([]UserRecord, 0, len(v.Users))
	for _, u := range v.Users {
		users = append(users, *cloneUserRecord(u))
	}
	slices.SortFunc(users, func(a, b UserRecord) int {
		return cmp.Compare(a.Username, b.Username)
	})

	keys := make([]APIKeyRecord, 0, len(v.APIKeys))
	for _, k := range v.APIKeys {
		keys = append(keys, *cloneAPIKeyRecord(k))
	}
	slices.SortFunc(keys, func(a, b APIKeyRecord) int {
		return cmp.Compare(a.ID, b.ID)
	})

	w := snapshotWire{
		Version: snapshotVersion,
		Epoch:   v.Epoch,
		Users:   users,
		APIKeys: keys,
	}
	data, err := json.Marshal(w)
	if err != nil {
		return nil, fmt.Errorf("clusterauth: encode snapshot: %w", err)
	}
	if len(data) > MaxSnapshotBytes {
		return nil, ErrSnapshotTooLarge
	}
	return data, nil
}

// decodeSnapshot validates and reconstructs an immutable SnapshotView from
// snapshot bytes, enforcing strict size/count bounds and uniqueness invariants.
func decodeSnapshot(data []byte) (*SnapshotView, error) {
	if len(data) == 0 {
		return newEmptyView(), nil
	}
	if len(data) > MaxSnapshotBytes {
		return nil, ErrSnapshotTooLarge
	}

	var w snapshotWire
	if err := decodeStrictJSON(data, &w); err != nil {
		return nil, fmt.Errorf("clusterauth: decode snapshot: %w", err)
	}
	if w.Version != snapshotVersion {
		return nil, fmt.Errorf("clusterauth: unsupported snapshot version %d", w.Version)
	}
	if len(w.Users) > MaxUsers {
		return nil, fmt.Errorf("clusterauth: snapshot user count %d exceeds limit %d", len(w.Users), MaxUsers)
	}
	if len(w.APIKeys) > MaxAPIKeys {
		return nil, fmt.Errorf("clusterauth: snapshot api key count %d exceeds limit %d", len(w.APIKeys), MaxAPIKeys)
	}

	view := &SnapshotView{
		Epoch:         w.Epoch,
		Users:         make(map[string]*UserRecord, len(w.Users)),
		APIKeys:       make(map[string]*APIKeyRecord, len(w.APIKeys)),
		APIKeysByHash: make(map[string]*APIKeyRecord, len(w.APIKeys)),
	}

	for i := range w.Users {
		u := w.Users[i]
		if err := validateUserRecord(u); err != nil {
			return nil, fmt.Errorf("clusterauth: snapshot user[%d]: %w", i, err)
		}
		if _, dup := view.Users[u.Username]; dup {
			return nil, fmt.Errorf("clusterauth: snapshot duplicate user %q", u.Username)
		}
		view.Users[u.Username] = cloneUserRecord(&u)
	}

	for i := range w.APIKeys {
		k := w.APIKeys[i]
		if err := validateAPIKeyRecord(k); err != nil {
			return nil, fmt.Errorf("clusterauth: snapshot api key[%d]: %w", i, err)
		}
		if _, dup := view.APIKeys[k.ID]; dup {
			return nil, fmt.Errorf("clusterauth: snapshot duplicate api key id %q", k.ID)
		}
		if _, dup := view.APIKeysByHash[k.KeyHash]; dup {
			return nil, fmt.Errorf("clusterauth: snapshot duplicate api key hash for id %q", k.ID)
		}
		cp := cloneAPIKeyRecord(&k)
		view.APIKeys[cp.ID] = cp
		view.APIKeysByHash[cp.KeyHash] = cp
	}

	return view, nil
}
