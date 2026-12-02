package auth

import (
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"hash"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

// RabbitMQ's password hashing modules, by the names it stores and exports as
// a user's hashing_algorithm. A stored hash is base64(salt ++ H(salt ++
// password)) with a 4-byte random salt (rabbit_password:hash/2).
const (
	HashingSHA256 = "rabbit_password_hashing_sha256"
	HashingSHA512 = "rabbit_password_hashing_sha512"
	HashingMD5    = "rabbit_password_hashing_md5"

	// DefaultHashingAlgorithm is RabbitMQ's default password_hashing_module.
	// It is also what an absent hashing_algorithm means.
	DefaultHashingAlgorithm = HashingSHA256

	// hashingBcrypt is how a bcrypt hash is reported. bcrypt is not a
	// RabbitMQ module; it is recognised by its "$2" prefix, never by this name.
	hashingBcrypt = "bcrypt"

	saltLen = 4
)

// Errors returned by ValidatePasswordHash, worded as RabbitMQ's 400 reasons.
var (
	ErrUnsupportedHashingAlgorithm = errors.New("unsupported_hashing_algorithm")
	ErrPasswordHashNotBase64       = errors.New("not_base64")
)

func hasher(algorithm string) func() hash.Hash {
	switch algorithm {
	case "", HashingSHA256:
		return sha256.New
	case HashingSHA512:
		return sha512.New
	case HashingMD5:
		return md5.New
	}
	return nil
}

// isBcrypt reports whether stored is a bcrypt hash. Base64 has no '$', so a
// RabbitMQ hash can never be mistaken for one.
func isBcrypt(stored string) bool {
	return strings.HasPrefix(stored, "$2")
}

// HashPassword salts and hashes password with the default algorithm and
// returns the algorithm name and the stored form.
func HashPassword(password string) (algorithm, stored string, err error) {
	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", "", err
	}
	return DefaultHashingAlgorithm, saltedHash(sha256.New, salt, password), nil
}

func saltedHash(newHash func() hash.Hash, salt []byte, password string) string {
	h := newHash()
	h.Write(salt)
	h.Write([]byte(password))
	return base64.StdEncoding.EncodeToString(h.Sum(append([]byte(nil), salt...)))
}

// VerifyPassword reports whether password matches a stored hash. algorithm is
// the user's hashing_algorithm ("" means the default); a bcrypt hash is
// verified as bcrypt whatever algorithm says. The digest comparison is
// constant-time.
func VerifyPassword(algorithm, stored, password string) bool {
	if isBcrypt(stored) {
		return bcrypt.CompareHashAndPassword([]byte(stored), []byte(password)) == nil
	}
	newHash := hasher(algorithm)
	if newHash == nil {
		return false
	}
	raw, err := base64.StdEncoding.DecodeString(stored)
	if err != nil || len(raw) <= saltLen {
		return false
	}
	want := saltedHash(newHash, raw[:saltLen], password)
	return subtle.ConstantTimeCompare([]byte(want), []byte(stored)) == 1
}

// ValidatePasswordHash checks a pre-hashed password as RabbitMQ does on
// PUT /api/users and definitions import: the algorithm must be a known module
// and the hash must be base64. An empty hash means "no password". A bcrypt
// hash is accepted so users provisioned with one keep working, including
// under the "bcrypt" name a definitions export reports it by.
func ValidatePasswordHash(algorithm, stored string) error {
	if algorithm == hashingBcrypt && isBcrypt(stored) {
		return nil
	}
	if hasher(algorithm) == nil {
		return ErrUnsupportedHashingAlgorithm
	}
	if stored == "" || isBcrypt(stored) {
		return nil
	}
	if _, err := base64.StdEncoding.DecodeString(stored); err != nil {
		return ErrPasswordHashNotBase64
	}
	return nil
}

// ReportedHashingAlgorithm is the hashing_algorithm shown for a stored hash.
func ReportedHashingAlgorithm(algorithm, stored string) string {
	if isBcrypt(stored) {
		return hashingBcrypt
	}
	if algorithm == "" {
		return DefaultHashingAlgorithm
	}
	return algorithm
}
