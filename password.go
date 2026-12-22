package main

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
)

// passwordHashName starts a password hash, which reads "pbkdf2-sha256$<iterations>$<salt>$<key>" with
// the salt and the key in base64. The key is PBKDF2's output under HMAC-SHA-256.
const passwordHashName = "pbkdf2-sha256"

// hashIterations is the count that OWASP's Password Storage Cheat Sheet gives for
// PBKDF2-HMAC-SHA-256. It is a variable so that a test can lower it.
var hashIterations = 600_000

// derivations bounds the key derivations that run at once, each of which takes a processor for
// hashIterations rounds.
var derivations = make(chan struct{}, 4)

// randomBytes returns a slice that rand.Read fills whole, since rand.Read ends the process when it fails.
func randomBytes(length int) []byte {
	filled := make([]byte, length)
	rand.Read(filled)
	return filled
}

// hashPassword returns the hash of a password under a new salt of 16 bytes.
func hashPassword(password string) (string, error) {
	salt := randomBytes(16)
	derivations <- struct{}{}
	key, err := pbkdf2.Key(sha256.New, password, salt, hashIterations, sha256.Size)
	<-derivations
	encode := base64.RawStdEncoding.EncodeToString
	return strings.Join([]string{passwordHashName, strconv.Itoa(hashIterations), encode(salt), encode(key)}, "$"), err
}

// A passwordCheck holds a password hash's fields, and the authentication code of the last password that verified, under
// a key made for this process, so a repeated password costs one HMAC in place of the key derivation.
type passwordCheck struct {
	iterations        int
	salt, key         []byte
	authenticationKey []byte
	verified          atomic.Pointer[[]byte]
}

func readPasswordHash(hash string) (*passwordCheck, error) {
	parts := strings.Split(hash, "$")
	if len(parts) != 4 || parts[0] != passwordHashName {
		return nil, errors.New("A password hash is a line that \"gologdb hash\" printed.")
	}
	iterations, err := strconv.Atoi(parts[1])
	if err != nil {
		return nil, err
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, err
	}
	key, err := base64.RawStdEncoding.DecodeString(parts[3])
	if err != nil {
		return nil, err
	}
	return &passwordCheck{iterations: iterations, salt: salt, key: key, authenticationKey: randomBytes(sha256.Size)}, nil
}

// accepts reports whether a password is the hash's. A password other than the last verified one
// costs a key derivation, whichever hash it is checked against.
func (check *passwordCheck) accepts(password string) bool {
	authenticationCode := hmac.New(sha256.New, check.authenticationKey)
	authenticationCode.Write([]byte(password))
	sum := authenticationCode.Sum(nil)
	matches := func() bool {
		verified := check.verified.Load()
		return verified != nil && hmac.Equal(sum, *verified)
	}
	if matches() {
		return true
	}
	derivations <- struct{}{}
	defer func() { <-derivations }()
	// Another caller may have verified the same password while this one waited.
	if matches() {
		return true
	}
	key, err := pbkdf2.Key(sha256.New, password, check.salt, check.iterations, len(check.key))
	if err != nil || subtle.ConstantTimeCompare(key, check.key) != 1 {
		return false
	}
	check.verified.Store(&sum)
	return true
}
