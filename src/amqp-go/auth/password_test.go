package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

// Vectors in RabbitMQ's stored form. rmqSHA256 was exported by rabbitmq:4.4.0
// (GET /api/definitions) for a user created with password "pw". The sha512 and
// md5 vectors use salt 01020304 and were accepted by rabbitmq:4.4.0 through
// PUT /api/users with those hashing_algorithm values (login returned 200).
const (
	rmqSHA256 = "JaomrmBikZVcpIt6Oy82ao4HGL30uurnE099mcqm0TSl4qNG"
	rmqSHA512 = "AQIDBIhFvXlQbG+sPpWyw9/h0b71exKoSIb+73U+PsEeSif2X6WEzS9AxlS2NIJ72XZoEATBrTnSD89EJqeN2qmElxs="
	rmqMD5    = "AQIDBJdFov7+vNhlAPTm6TP5Axs="
)

func TestVerifyPasswordRabbitMQVectors(t *testing.T) {
	cases := []struct{ algorithm, stored, password string }{
		{HashingSHA256, rmqSHA256, "pw"},
		{"", rmqSHA256, "pw"}, // absent hashing_algorithm means the default module
		{HashingSHA512, rmqSHA512, "pw5"},
		{HashingMD5, rmqMD5, "pwm"},
	}
	for _, c := range cases {
		if !VerifyPassword(c.algorithm, c.stored, c.password) {
			t.Errorf("%q: correct password rejected", c.algorithm)
		}
		if VerifyPassword(c.algorithm, c.stored, c.password+"x") {
			t.Errorf("%q: wrong password accepted", c.algorithm)
		}
	}
	if VerifyPassword(HashingSHA512, rmqSHA256, "pw") {
		t.Error("sha256 hash verified under sha512")
	}
	if VerifyPassword("bogus", rmqSHA256, "pw") {
		t.Error("unknown algorithm verified")
	}
}

func TestHashPasswordDefaultsToSaltedSHA256(t *testing.T) {
	algorithm, stored, err := HashPassword("pw")
	if err != nil {
		t.Fatal(err)
	}
	if algorithm != HashingSHA256 {
		t.Fatalf("algorithm = %q, want %q", algorithm, HashingSHA256)
	}
	raw, err := base64.StdEncoding.DecodeString(stored)
	if err != nil || len(raw) != 4+32 {
		t.Fatalf("stored hash %q is not base64(4-byte salt ++ sha256): %d bytes, %v", stored, len(raw), err)
	}
	if !VerifyPassword(algorithm, stored, "pw") {
		t.Fatal("fresh hash does not verify")
	}
	if _, again, _ := HashPassword("pw"); again == stored {
		t.Fatal("two hashes of one password are equal: salt is not random")
	}
}

func TestVerifyPasswordKeepsBcrypt(t *testing.T) {
	h, err := bcrypt.GenerateFromPassword([]byte("pw"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, algorithm := range []string{"", HashingSHA256} {
		if !VerifyPassword(algorithm, string(h), "pw") || VerifyPassword(algorithm, string(h), "no") {
			t.Fatalf("bcrypt hash with algorithm %q not verified as bcrypt", algorithm)
		}
	}
}

func TestValidatePasswordHash(t *testing.T) {
	if err := ValidatePasswordHash("bogus", rmqSHA256); !errors.Is(err, ErrUnsupportedHashingAlgorithm) {
		t.Errorf("bogus algorithm: %v", err)
	}
	if err := ValidatePasswordHash("", "not base64!!"); !errors.Is(err, ErrPasswordHashNotBase64) {
		t.Errorf("bad base64: %v", err)
	}
	for _, ok := range []struct{ a, h string }{{"", rmqSHA256}, {HashingMD5, ""}, {"", "$2a$04$abcdefghijklmnopqrstuv"}} {
		if err := ValidatePasswordHash(ok.a, ok.h); err != nil {
			t.Errorf("ValidatePasswordHash(%q, %q) = %v", ok.a, ok.h, err)
		}
	}
}

// TestUpsertUserStoresSHA256 pins that a user created with a password is
// stored in RabbitMQ's default form, not bcrypt.
func TestUpsertUserStoresSHA256(t *testing.T) {
	ra, _ := newTestRaftAuth()
	if err := ra.UpsertUser(context.Background(), "u", "pw", nil, nil, false, nil, nil, false); err != nil {
		t.Fatal(err)
	}
	rec := ra.Machine().View().Users["u"]
	if rec.HashingAlgorithm != HashingSHA256 {
		t.Fatalf("hashing_algorithm = %q", rec.HashingAlgorithm)
	}
	if _, err := base64.StdEncoding.DecodeString(rec.PasswordHash); err != nil {
		t.Fatalf("stored hash %q is not RabbitMQ form: %v", rec.PasswordHash, err)
	}
	if _, err := ra.Authenticate("u", "pw"); err != nil {
		t.Fatal(err)
	}
	if _, err := ra.Authenticate("u", "px"); err == nil {
		t.Fatal("wrong password accepted")
	}
}

// TestDummyHashIsDefaultAlgorithm: an unknown user must cost what a default
// user costs, so the dummy is a default-algorithm hash, not bcrypt.
func TestDummyHashIsDefaultAlgorithm(t *testing.T) {
	if isBcrypt(string(dummyHash())) {
		t.Fatal("dummy hash is bcrypt")
	}
	if err := ValidatePasswordHash(DefaultHashingAlgorithm, string(dummyHash())); err != nil {
		t.Fatal(err)
	}
}

// BenchmarkVerifyPassword compares the per-login cost of the default
// algorithm with legacy bcrypt and with the HMAC-SHA256 a verified-credential
// cache would need to compute its key; the cache only pays if the last is
// much cheaper than the first.
func BenchmarkVerifyPassword(b *testing.B) {
	_, sha, _ := HashPassword("benchpw")
	bc, _ := bcrypt.GenerateFromPassword([]byte("benchpw"), bcrypt.DefaultCost)
	b.Run("sha256", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if !VerifyPassword(HashingSHA256, sha, "benchpw") {
				b.Fatal("mismatch")
			}
		}
	})
	b.Run("bcrypt10", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if !VerifyPassword("", string(bc), "benchpw") {
				b.Fatal("mismatch")
			}
		}
	})
	b.Run("cachekey_hmac", func(b *testing.B) {
		key := make([]byte, 32)
		for i := 0; i < b.N; i++ {
			m := hmac.New(sha256.New, key)
			m.Write([]byte("bench\x00benchpw"))
			_ = m.Sum(nil)
		}
	})
}
