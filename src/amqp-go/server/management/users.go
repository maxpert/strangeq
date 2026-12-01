package management

import (
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"sync"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/internal/clusterauth"
)

// userRecord is the public projection of an authentication record.
type userRecord struct {
	Name string
	Tags []string
}

// permissionRecord is one {user,vhost,configure,write,read} triple.
type permissionRecord struct {
	User      string
	VHost     string
	Configure string
	Write     string
	Read      string
}

// userProjection contains only fields safe to expose on management reads.
type userProjection struct {
	users []userRecord
	perms []permissionRecord
}

// userSource uses the live Raft view when configured, or a reloadable auth
// file for embedded servers that use file-backed authentication.
type userSource struct {
	path string
	raft *clusterauth.Machine

	mu       sync.RWMutex
	file     userProjection
	previous map[string]auth.UserEntry
}

// reload returns the usernames with changed or removed authentication records.
// If the new file cannot be loaded, keep the previous view just as the file
// authenticator does.
func (u *userSource) reload() []string {
	if u.raft != nil || u.path == "" {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()

	data, err := os.ReadFile(u.path)
	if err != nil {
		return nil
	}
	var raw auth.AuthFile
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil
	}

	next := make(map[string]auth.UserEntry, len(raw.Users))
	var file userProjection
	for i := range raw.Users {
		entry := &raw.Users[i]
		next[entry.Username] = *entry
		file.users = append(file.users, userRecord{Name: entry.Username, Tags: entry.Tags})
		for _, vp := range entry.VHostPermissions {
			file.perms = append(file.perms, permissionRecord{
				User:      entry.Username,
				VHost:     vp.VHost,
				Configure: vp.Permission.Configure,
				Write:     vp.Permission.Write,
				Read:      vp.Permission.Read,
			})
		}
	}
	var changed []string
	for name := range u.previous {
		prev := u.previous[name]
		if entry, exists := next[name]; !exists || !reflect.DeepEqual(prev, entry) {
			changed = append(changed, name)
		}
	}
	u.previous, u.file = next, file
	return changed
}

func (u *userSource) snapshot() userProjection {
	if u.raft == nil {
		u.mu.RLock()
		defer u.mu.RUnlock()
		return u.file
	}

	view := u.raft.View()
	names := make([]string, 0, len(view.Users))
	for name := range view.Users {
		names = append(names, name)
	}
	sort.Strings(names)
	out := userProjection{users: make([]userRecord, 0, len(names))}
	for _, name := range names {
		record := view.Users[name]
		out.users = append(out.users, userRecord{Name: name, Tags: record.Tags})
		for vhost, p := range record.Permissions {
			out.perms = append(out.perms, permissionRecord{
				User: name, VHost: vhost, Configure: p.Configure, Write: p.Write, Read: p.Read,
			})
		}
	}
	sort.Slice(out.perms, func(i, j int) bool {
		a, b := out.perms[i], out.perms[j]
		if a.User == b.User {
			return a.VHost < b.VHost
		}
		return a.User < b.User
	})
	return out
}

func (p userProjection) get(name string) (userRecord, bool) {
	for _, r := range p.users {
		if r.Name == name {
			return r, true
		}
	}
	return userRecord{}, false
}

func (p userProjection) permissionsFor(user string) []permissionRecord {
	var out []permissionRecord
	for _, record := range p.perms {
		if record.User == user {
			out = append(out, record)
		}
	}
	return out
}

func (p userProjection) permission(vhost, user string) (permissionRecord, bool) {
	for _, record := range p.perms {
		if record.User == user && record.VHost == vhost {
			return record, true
		}
	}
	return permissionRecord{}, false
}
