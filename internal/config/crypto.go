package config

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// Secret values in app_configs are stored as "v1:" + base64(nonce|ciphertext|tag),
// AES-256-GCM with a 12-byte nonce. core-api writes them with node:crypto in the
// same layout; keep the two in step.
const encryptedPrefix = "v1:"

func decodeKey(encoded string) ([]byte, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return nil, fmt.Errorf("must be base64: %w", err)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("must decode to 32 bytes, got %d", len(key))
	}
	return key, nil
}

// DecryptValue opens a value written by core-api.
func DecryptValue(encodedKey, stored string) (string, error) {
	key, err := decodeKey(encodedKey)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(stored, encryptedPrefix) {
		return "", errors.New("unknown encryption format")
	}
	blob, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(stored, encryptedPrefix))
	if err != nil {
		return "", fmt.Errorf("decode ciphertext: %w", err)
	}

	gcm, err := newGCM(key)
	if err != nil {
		return "", err
	}
	if len(blob) < gcm.NonceSize()+gcm.Overhead() {
		return "", errors.New("ciphertext too short")
	}
	nonce, sealed := blob[:gcm.NonceSize()], blob[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, sealed, nil)
	if err != nil {
		return "", errors.New("decrypt failed: wrong CONFIG_ENCRYPTION_KEY or tampered value")
	}
	return string(plain), nil
}

// EncryptValue is the inverse of DecryptValue. The service only reads secrets;
// this exists so tests can prove the format round-trips.
func EncryptValue(encodedKey, plain string) (string, error) {
	key, err := decodeKey(encodedKey)
	if err != nil {
		return "", err
	}
	gcm, err := newGCM(key)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plain), nil)
	return encryptedPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
