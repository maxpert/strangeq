package management

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterauth"
)

type topicPermView struct {
	User      string                 `json:"user"`
	Vhost     string                 `json:"vhost"`
	Exchange  string                 `json:"exchange"`
	Write     string                 `json:"write"`
	Read      string                 `json:"read"`
	TopicACLs []clusterauth.TopicACL `json:"topic_acls"`
}

func putTopicPerm(t *testing.T, re *raftAuthEnv, user string, body map[string]any) {
	t.Helper()
	wantStatus(t, re.do(http.MethodPut, "/api/topic-permissions/%2F/"+user, re.jsonBody(t, body), basicAuthHeader()), http.StatusNoContent)
}

func TestTopicPermissions_ReadBack(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()
	putTopicPerm(t, re, "reader", map[string]any{"exchange": "amq.topic", "write": "orders/#", "read": "orders/+"})

	want := topicPermView{User: "reader", Vhost: "/", Exchange: "amq.topic", Write: "orders/#", Read: "orders/+"}
	check := func(got topicPermView) {
		t.Helper()
		acls := got.TopicACLs
		got.TopicACLs = nil
		if got.User != want.User || got.Vhost != want.Vhost || got.Exchange != want.Exchange || got.Write != want.Write || got.Read != want.Read {
			t.Fatalf("topic permission = %+v, want %+v", got, want)
		}
		if len(acls) != 2 || acls[0].Action != clusterauth.ActionPublish || acls[1].Action != clusterauth.ActionSubscribe {
			t.Fatalf("topic_acls = %+v, want the ordered publish and subscribe ACLs", acls)
		}
	}

	one := re.do(http.MethodGet, "/api/topic-permissions/%2F/reader", nil, hdr)
	wantStatus(t, one, http.StatusOK)
	check(decode[topicPermView](t, one))

	for _, path := range []string{"/api/topic-permissions", "/api/vhosts/%2F/topic-permissions", "/api/users/reader/topic-permissions"} {
		rec := re.do(http.MethodGet, path, nil, hdr)
		wantStatus(t, rec, http.StatusOK)
		list := decode[[]topicPermView](t, rec)
		if len(list) != 1 {
			t.Fatalf("GET %s = %s, want one entry", path, rec.Body.String())
		}
		check(list[0])
	}

	wantStatus(t, re.do(http.MethodGet, "/api/topic-permissions/%2F/admin", nil, hdr), http.StatusNotFound)
	rec := re.do(http.MethodGet, "/api/users/admin/topic-permissions", nil, hdr)
	wantStatus(t, rec, http.StatusOK)
	if got := decode[[]topicPermView](t, rec); len(got) != 0 {
		t.Fatalf("user without topic ACLs = %+v, want []", got)
	}

	wantStatus(t, re.do(http.MethodDelete, "/api/topic-permissions/%2F/reader", nil, hdr), http.StatusNoContent)
	wantStatus(t, re.do(http.MethodGet, "/api/topic-permissions/%2F/reader", nil, hdr), http.StatusNotFound)
}

func TestTopicPermissions_OrderedACLsRoundTrip(t *testing.T) {
	re := newRaftAuthEnv(t)
	putTopicPerm(t, re, "reader", map[string]any{"topic_acls": []clusterauth.TopicACL{
		{Action: clusterauth.ActionPublish, Permission: clusterauth.PermDeny, Topic: "secret/#"},
		{Action: clusterauth.ActionAll, Permission: clusterauth.PermAllow, Topic: "pub/#"},
	}})
	rec := re.do(http.MethodGet, "/api/topic-permissions/%2F/reader", nil, basicAuthHeader())
	wantStatus(t, rec, http.StatusOK)
	got := decode[topicPermView](t, rec)
	if len(got.TopicACLs) != 2 || got.TopicACLs[0].Topic != "secret/#" || got.TopicACLs[0].Permission != clusterauth.PermDeny || got.TopicACLs[1].Topic != "pub/#" {
		t.Fatalf("topic_acls = %+v, want the written order preserved", got.TopicACLs)
	}
	if got.Write != "pub/#" || got.Read != "pub/#" {
		t.Fatalf("write/read = %q/%q, want the allow-all filter on both", got.Write, got.Read)
	}
}

func TestTopicPermissions_DefinitionsRoundTrip(t *testing.T) {
	src := newRaftAuthBrokerEnv(t)
	hdr := basicAuthHeader()
	putTopicPerm(t, src, "reader", map[string]any{"write": "orders/#", "read": "orders/+"})
	export := src.do(http.MethodGet, "/api/definitions", nil, hdr)
	wantStatus(t, export, http.StatusOK)
	var doc struct {
		TopicPermissions []topicPermView `json:"topic_permissions"`
	}
	if err := json.Unmarshal(export.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.TopicPermissions) != 1 || doc.TopicPermissions[0].User != "reader" || doc.TopicPermissions[0].Write != "orders/#" || doc.TopicPermissions[0].Exchange != "amq.topic" {
		t.Fatalf("exported topic_permissions = %+v", doc.TopicPermissions)
	}

	dst := newRaftAuthBrokerEnv(t)
	rec := importDefs(t, dst.env, "", export.Body.Bytes(), nil)
	wantStatus(t, rec, http.StatusOK)
	res := decode[defsImportResponse](t, rec)
	if len(res.Failed) != 0 {
		t.Fatalf("import failed items: %+v", res.Failed)
	}
	acls := dst.ra.Machine().View().Users["reader"].TopicACLs
	if len(acls) != 2 || acls[0].Topic != "orders/#" || acls[1].Topic != "orders/+" {
		t.Fatalf("imported topic ACLs = %+v", acls)
	}
}
