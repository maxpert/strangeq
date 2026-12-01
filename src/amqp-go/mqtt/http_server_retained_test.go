package mqtt

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
)

type retainedHTTPTestAuthenticator struct{}

func (retainedHTTPTestAuthenticator) Authenticate(username, _ string) (*interfaces.User, error) {
	return &interfaces.User{Username: username}, nil
}

func (retainedHTTPTestAuthenticator) AuthorizeMQTT(_, _, action, topic string, _ uint8, _ bool) bool {
	return action == "subscribe" && topic != "alpha/secret"
}

func TestHTTPRetainedListPrefixOrderingACLAndDollarIsolation(t *testing.T) {
	broker := NewServer(Config{})
	broker.Retained().Set("unrelated/large", RetainedMessage{Payload: make([]byte, 1<<20)})
	broker.Retained().Set("alpha/z", RetainedMessage{Payload: []byte("z"), QoS: 1})
	broker.Retained().Set("alpha/a", RetainedMessage{Payload: []byte("a"), QoS: 2})
	broker.Retained().Set("alpha/secret", RetainedMessage{Payload: []byte("denied")})
	broker.Retained().Set("$SYS/broker/version", RetainedMessage{Payload: []byte("1.0")})

	server := NewHTTPServer(HTTPConfig{
		Server:        broker,
		Authenticator: retainedHTTPTestAuthenticator{},
	})

	request := func(target string) []httpRetainedView {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, target, http.NoBody)
		req.SetBasicAuth("reader", "password")
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, req)
		if recorder.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, body = %s", target, recorder.Code, recorder.Body.String())
		}
		var views []httpRetainedView
		if err := json.Unmarshal(recorder.Body.Bytes(), &views); err != nil {
			t.Fatalf("decode GET %s: %v", target, err)
		}
		return views
	}

	topics := func(views []httpRetainedView) []string {
		out := make([]string, len(views))
		for i, view := range views {
			out[i] = view.Topic
		}
		return out
	}

	if got, want := topics(request("/retained?prefix=alpha%2F")), []string{"alpha/a", "alpha/z"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("prefixed retained topics = %v, want %v", got, want)
	}
	if got := topics(request("/retained?prefix=%24SYS")); len(got) != 0 {
		t.Fatalf("system-prefixed retained topics = %v, want none", got)
	}
}
