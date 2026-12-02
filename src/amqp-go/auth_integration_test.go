package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/server"
	"golang.org/x/crypto/bcrypt"
)

type anonymousAuth struct{}

func (a *anonymousAuth) Mechanism() string { return "ANONYMOUS" }
func (a *anonymousAuth) Response() string  { return "" }

func writeRootTestAuthFile(t *testing.T, path string) {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte("guest"), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("Failed to hash password: %v", err)
	}
	authFile := struct {
		Users []auth.UserEntry `json:"users"`
	}{
		Users: []auth.UserEntry{
			{
				Username:     "guest",
				PasswordHash: string(hash),
				VHostPermissions: []interfaces.VHostPermission{
					{VHost: "/", Permission: interfaces.Permission{Configure: ".*", Write: ".*", Read: ".*"}},
				},
				Tags:         []string{"administrator"},
				LoopbackOnly: true,
			},
		},
	}
	data, err := json.MarshalIndent(authFile, "", "  ")
	if err != nil {
		t.Fatalf("Failed to marshal auth file: %v", err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("Failed to write auth file: %v", err)
	}
}

func TestAuthenticationPLAIN(t *testing.T) {
	authFile := filepath.Join(t.TempDir(), "test_auth_plain.json")
	writeRootTestAuthFile(t, authFile)

	cfg := config.DefaultConfig()
	addr := freeAddr(t)
	cfg.Network.Address = addr
	cfg.Storage.Path = t.TempDir()
	cfg.Security.AuthenticationEnabled = true
	cfg.Security.AuthenticationFilePath = authFile
	cfg.Security.AuthMechanisms = []string{"PLAIN"}

	authenticator, err := auth.NewFileAuthenticator(authFile)
	if err != nil {
		t.Fatalf("Failed to create authenticator: %v", err)
	}

	registry := auth.DefaultRegistry()

	// Create server
	srv := newIsolatedTestServer(t, cfg)
	srv.Authenticator = authenticator
	srv.MechanismRegistry = server.NewMechanismRegistryAdapter(registry)

	// Start server in background and wait for its listener to bind.
	waitForListening(t, srv)

	// Test successful authentication with guest/guest
	t.Run("SuccessfulAuthentication", func(t *testing.T) {
		conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
		if err != nil {
			t.Fatalf("Failed to connect with valid credentials: %v", err)
		}
		defer conn.Close()

		// Create channel to verify connection works
		ch, err := conn.Channel()
		if err != nil {
			t.Fatalf("Failed to create channel: %v", err)
		}
		defer ch.Close()

		t.Log("Successfully authenticated with guest/guest")
	})

	// Test failed authentication with wrong password
	t.Run("FailedAuthentication", func(t *testing.T) {
		conn, err := amqp.Dial("amqp://guest:wrongpass@" + addr + "/")
		if err == nil {
			conn.Close()
			t.Fatal("Expected authentication to fail with wrong password")
		}
		t.Logf("Authentication correctly failed: %v", err)
	})

	// Test failed authentication with unknown user
	t.Run("UnknownUser", func(t *testing.T) {
		conn, err := amqp.Dial("amqp://unknown:password@" + addr + "/")
		if err == nil {
			conn.Close()
			t.Fatal("Expected authentication to fail with unknown user")
		}
		t.Logf("Authentication correctly failed for unknown user: %v", err)
	})
}

func TestAuthenticationANONYMOUS(t *testing.T) {
	authFile := filepath.Join(t.TempDir(), "test_auth_anon.json")
	writeRootTestAuthFile(t, authFile)

	cfg := config.DefaultConfig()
	addr := freeAddr(t)
	cfg.Network.Address = addr
	cfg.Storage.Path = t.TempDir()
	cfg.Security.AuthenticationEnabled = true
	// Name the auth file the test wrote. Without it the path stays at the
	// default "./auth.json" and nothing reads the test's file. Building from this
	// config makes the builder construct the authenticator itself, exactly as
	// production does, and it refuses to bring up an auth-enabled server whose
	// auth file does not exist.
	cfg.Security.AuthenticationFilePath = authFile
	cfg.Security.AuthMechanisms = []string{"PLAIN", "ANONYMOUS"}

	authenticator, err := auth.NewFileAuthenticator(authFile)
	if err != nil {
		t.Fatalf("Failed to create authenticator: %v", err)
	}

	registry := auth.RegistryForMechanisms([]string{"PLAIN", "ANONYMOUS"})

	srv := newIsolatedTestServer(t, cfg)
	srv.Authenticator = authenticator
	srv.MechanismRegistry = server.NewMechanismRegistryAdapter(registry)

	// Start server in background and wait for its listener to bind.
	waitForListening(t, srv)

	// Test anonymous authentication (any credentials should work)
	t.Run("AnonymousAccess", func(t *testing.T) {
		conn, err := amqp.DialConfig("amqp://"+addr+"/", amqp.Config{
			SASL: []amqp.Authentication{
				&anonymousAuth{},
			},
		})
		if err != nil {
			t.Fatalf("Failed to connect with anonymous authentication: %v", err)
		}
		defer conn.Close()

		ch, err := conn.Channel()
		if err != nil {
			t.Fatalf("Failed to create channel: %v", err)
		}
		defer ch.Close()

		t.Log("Successfully connected with anonymous authentication")
	})
}

// TestAuthenticationDisabled tests that auth can be disabled
func TestAuthenticationDisabled(t *testing.T) {
	// Start server with authentication disabled
	cfg := config.DefaultConfig()
	addr := freeAddr(t)
	cfg.Network.Address = addr
	cfg.Storage.Path = t.TempDir()
	cfg.Security.AuthenticationEnabled = false

	// Create server
	srv := newIsolatedTestServer(t, cfg)

	// Start server in background and wait for its listener to bind.
	waitForListening(t, srv)

	// Test connection without authentication
	t.Run("NoAuthentication", func(t *testing.T) {
		conn, err := amqp.Dial("amqp://anything:anything@" + addr + "/")
		if err != nil {
			t.Fatalf("Failed to connect with disabled authentication: %v", err)
		}
		defer conn.Close()

		// Create channel to verify connection works
		ch, err := conn.Channel()
		if err != nil {
			t.Fatalf("Failed to create channel: %v", err)
		}
		defer ch.Close()

		t.Log("Successfully connected with authentication disabled")
	})
}

// TestAuthenticationWithMessaging tests that authenticated connections can publish/consume
func TestAuthenticationWithMessaging(t *testing.T) {
	authFile := filepath.Join(t.TempDir(), "test_auth_messaging.json")
	writeRootTestAuthFile(t, authFile)

	cfg := config.DefaultConfig()
	addr := freeAddr(t)
	cfg.Network.Address = addr
	cfg.Storage.Path = t.TempDir()
	cfg.Security.AuthenticationEnabled = true
	cfg.Security.AuthenticationFilePath = authFile
	cfg.Security.AuthMechanisms = []string{"PLAIN"}

	authenticator, err := auth.NewFileAuthenticator(authFile)
	if err != nil {
		t.Fatalf("Failed to create authenticator: %v", err)
	}

	registry := auth.DefaultRegistry()

	// Create server
	srv := newIsolatedTestServer(t, cfg)
	srv.Authenticator = authenticator
	srv.MechanismRegistry = server.NewMechanismRegistryAdapter(registry)

	// Start server in background and wait for its listener to bind.
	waitForListening(t, srv)

	// Connect with valid credentials
	conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	// Create channel
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("Failed to create channel: %v", err)
	}
	defer ch.Close()

	// Declare queue
	queueName := "test_auth_queue"
	_, err = ch.QueueDeclare(
		queueName,
		true,  // durable
		false, // auto-delete
		false, // exclusive
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		t.Fatalf("Failed to declare queue: %v", err)
	}

	// Publish message
	testMessage := "authenticated message"
	err = ch.Publish(
		"",        // exchange
		queueName, // routing key
		false,     // mandatory
		false,     // immediate
		amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(testMessage),
		},
	)
	if err != nil {
		t.Fatalf("Failed to publish message: %v", err)
	}

	// Consume message
	msgs, err := ch.Consume(
		queueName,
		"",    // consumer tag
		true,  // auto-ack
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,   // arguments
	)
	if err != nil {
		t.Fatalf("Failed to consume: %v", err)
	}

	// Wait for message
	select {
	case msg := <-msgs:
		if string(msg.Body) != testMessage {
			t.Errorf("Expected message '%s', got '%s'", testMessage, string(msg.Body))
		}
		t.Logf("Successfully published and consumed authenticated message: %s", string(msg.Body))
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for message")
	}
}
