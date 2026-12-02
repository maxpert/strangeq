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

// userRecord is the management projection of an authentication record.
// PasswordHash is read only by the definitions export, as in RabbitMQ;
// user reads (userInfo) never carry it.
type userRecord struct {
	Name             string
	Tags             []string
	HashingAlgorithm string
	HasPassword      bool
	PasswordHash     string
}

func newUserRecord(name string, tags []string, algorithm, hash string) userRecord {
	return userRecord{
		Name:             name,
		Tags:             tags,
		HashingAlgorithm: auth.ReportedHashingAlgorithm(algorithm, hash),
		HasPassword:      hash != "",
		PasswordHash:     hash,
	}
}

// permissionRecord is one {user,vhost,configure,write,read} triple.
type permissionRecord struct {
	User      string
	VHost     string
	Configure string
	Write     string
	Read      string
}

// userProjection is the user store as the management API sees it.
type userProjection struct {
	users []userRecord
	perms []permissionRecord
	// topicACLs is each user's ordered MQTT topic ACLs, users with none
	// omitted. Only the Raft store carries topic ACLs.
	topicACLs []userTopicACLs
}

type userTopicACLs struct {
	User string
	ACLs []clusterauth.TopicACL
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
		file.users = append(file.users, newUserRecord(entry.Username, entry.Tags, entry.HashingAlgorithm, entry.PasswordHash))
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
		out.users = append(out.users, newUserRecord(name, record.Tags, record.HashingAlgorithm, record.PasswordHash))
		if len(record.TopicACLs) > 0 {
			out.topicACLs = append(out.topicACLs, userTopicACLs{User: name, ACLs: record.TopicACLs})
		}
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
