package helpers

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/big"

	"golang.org/x/crypto/argon2"
)

const (
	Memory      = 64 * 1024 // 64 MB
	Iterations  = 3
	Parallelism = 2
	KeyLength   = 32 // For AES-256
)

const (
	EncryptionV1 int = iota
	EncryptionV2
)

// RandStr will generate a random alphanumeric string of the specified length.
func RandStr(strSize int) string {
	dictionary := "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	return StringWithCharset(strSize, dictionary)
}

// RandStrNoCaps will generate a random alphanumeric string of the specified length.
func RandStrNoCaps(strSize int) string {
	dictionary := "abcdefghijklmnopqrstuvwxyz0123456789"
	return StringWithCharset(strSize, dictionary)
}

func StringWithCharset(length int, charset string) string {
	b := make([]byte, length)
	charsetLen := big.NewInt(int64(len(charset)))

	for i := range b {
		idx, _ := rand.Int(rand.Reader, charsetLen)
		idx64 := idx.Int64()
		b[i] = charset[idx64]
	}
	return string(b)
}

// Encrypt will encrypt the given plain text string.
// Deprecated: Use DecryptV1 instead.
func EncryptV1(msg, key string, iv []byte) (string, error) {
	src := []byte(msg)
	dst := make([]byte, len(src))

	aesBlockEncrypter, err := aes.NewCipher([]byte(key))
	if err != nil {
		return "", err
	}

	//nolint:staticcheck // SA1019: CFB is deprecated (unauthenticated, not FIPS 140-3 validated); AEAD migration to an authenticated cipher is pending.
	aesEncrypter := cipher.NewCFBEncrypter(aesBlockEncrypter, iv)
	aesEncrypter.XORKeyStream(dst, src)

	return base64.StdEncoding.EncodeToString(dst), nil
}

// Decrypt will decrypt the given encrypted string.
// Deprecated: Use DecryptV2 instead.
func DecryptV1(msg, key string, iv []byte) (string, error) {
	src, _ := base64.StdEncoding.DecodeString(msg)
	dst := make([]byte, len(src))

	aesBlockDecrypter, err := aes.NewCipher([]byte(key))
	if err != nil {
		return "", err
	}

	//nolint:staticcheck // SA1019: CFB is deprecated (unauthenticated, not FIPS 140-3 validated); AEAD migration to an authenticated cipher is pending. Decrypt path must be retained to read existing ciphertext during any future migration.
	aesDecrypter := cipher.NewCFBDecrypter(aesBlockDecrypter, iv)
	aesDecrypter.XORKeyStream(dst, src)

	return string(dst), nil
}

// Encrypt will encrypt the given plain text string.
func EncryptV2(msg string, salt []byte, encKey string) (string, []byte, error) {
	src := []byte(msg)

	key := argon2.IDKey([]byte(encKey), salt, Iterations, Memory, Parallelism, KeyLength)

	aesBlockEncrypter, err := aes.NewCipher([]byte(key))
	if err != nil {
		return "", nil, err
	}

	gcm, err := cipher.NewGCM(aesBlockEncrypter)
	if err != nil {
		return "", nil, err
	}

	nonceSize := gcm.NonceSize()
	nonce := make([]byte, nonceSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", nil, err
	}

	ciphertext := gcm.Seal(nil, nonce, src, nil)

	return base64.StdEncoding.EncodeToString(ciphertext), nonce, nil
}

// Decrypt will decrypt the given encrypted string.
func DecryptV2(msg string, salt []byte, nonce []byte, encKey string) (string, error) {
	src, _ := base64.StdEncoding.DecodeString(msg)

	// Re-derive the same key using the original salt
	key := argon2.IDKey([]byte(encKey), salt, Iterations, Memory, Parallelism, KeyLength)

	aesBlockDecrypter, err := aes.NewCipher([]byte(key))
	if err != nil {
		return "", err
	}

	gcm, err := cipher.NewGCM(aesBlockDecrypter)
	if err != nil {
		return "", err
	}

	plaintext, err := gcm.Open(nil, nonce, src, nil)
	if err != nil {
		return "", fmt.Errorf("decryption failed: %v", err)
	}

	return string(plaintext), nil
}

func DecryptCredential(version int, salt string, msg string, key string, nonce []byte) (string, error) {
	if salt == "" || msg == "" {
		return "", errors.New("salt and msg has to be set before getting the decrypted msg")
	}
	iv, err := decodeIv(salt)
	if err != nil {
		return "", err
	}
	if version == EncryptionV2 {
		return DecryptV2(msg, iv, nonce, key)
	} else {
		return DecryptV1(msg, key, iv)
	}
}

func EncryptCredential(msg string, salt string, key string) (string, []byte, error) {
	if salt == "" {
		return "", nil, errors.New("salt has to be set before writing the message")
	}

	iv, err := decodeIv(salt)
	if err != nil {
		return "", nil, err
	}

	encrypted, nonce, err := EncryptV2(msg, iv, key)
	if err != nil {
		return "", nil, err
	}

	return encrypted, nonce, nil
}

func decodeIv(salt string) ([]byte, error) {
	iv, err := base64.StdEncoding.DecodeString(salt)
	if err != nil {
		return []byte{}, err
	}
	return iv, nil
}

func generateIv(size int) ([]byte, error) {
	var bytes = make([]byte, size)
	rand.Read(bytes)
	if _, err := io.ReadFull(rand.Reader, bytes); err != nil {
		return nil, err
	}
	return bytes, nil
}

// GenerateSalt will generate a salt with the given size.
func GenerateSalt(size int) (string, error) {
	iv, err := generateIv(size)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(iv), nil
}

func GenerateCredential(encryptionKey string) (string, string, []byte, int, error) {
	salt, err := GenerateSalt(aes.BlockSize)
	if err != nil {
		return "", "", nil, 0, err
	}
	credential := RandStrNoCaps(25)
	encrypted, nonce, err := EncryptCredential(
		credential,
		salt,
		encryptionKey,
	)
	if err != nil {
		return "", "", nil, 0, err
	}
	return salt, encrypted, nonce, EncryptionV2, err
}
