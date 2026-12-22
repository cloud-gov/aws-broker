package helpers

import (
	"bytes"
	"crypto/aes"
	"testing"
)

func TestEncryptionV1(t *testing.T) {
	msg := "Very secure message"
	key := "12345678901234567890123456789012"
	iv, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted, _ := EncryptV1(msg, key, iv)

	if encrypted == msg {
		t.Error("encrypted and original can't be the same")
	}

	decrypted, _ := DecryptV1(encrypted, key, iv)

	if decrypted != msg {
		t.Error("decrypted should be the same as the original")
	}
}

func TestIvChangesEncryptionV1(t *testing.T) {
	msg := "Very secure message"
	key := "12345678901234567890123456789012"
	iv1, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	iv2, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted1, _ := EncryptV1(msg, key, iv1)
	encrypted2, _ := EncryptV1(msg, key, iv2)

	if encrypted1 == encrypted2 {
		t.Error("different ivs should return different strings")
	}
}

func TestKeyChangesEncryptionV1(t *testing.T) {
	msg := "Very secure message"
	key1 := "12345678901234567890123456789012"
	key2 := "21098765432109876543210987654321"
	iv, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted1, _ := EncryptV1(msg, key1, iv)
	encrypted2, _ := EncryptV1(msg, key2, iv)

	if encrypted1 == encrypted2 {
		t.Error("different ivs should return different strings")
	}
}

func TestEncryptionV2(t *testing.T) {
	msg := "Very secure message"
	key := "12345678901234567890123456789012"
	iv, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted, nonce, err := EncryptV2(msg, iv, key)
	if err != nil {
		t.Fatal(err)
	}

	if encrypted == msg {
		t.Error("encrypted and original can't be the same")
	}

	decrypted, err := DecryptV2(encrypted, iv, nonce, key)
	if err != nil {
		t.Fatal(err)
	}

	if decrypted != msg {
		t.Error("decrypted should be the same as the original")
	}
}

func TestIvChangesEncryptionV2(t *testing.T) {
	msg := "Very secure message"
	key := "12345678901234567890123456789012"
	iv1, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	iv2, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted1, nonce1, err := EncryptV2(msg, iv1, key)
	if err != nil {
		t.Fatal(err)
	}
	encrypted2, nonce2, err := EncryptV2(msg, iv2, key)
	if err != nil {
		t.Fatal(err)
	}

	if encrypted1 == encrypted2 {
		t.Error("different ivs should return different strings")
	}

	if bytes.Equal(nonce1, nonce2) {
		t.Error("nonces should never be the same")
	}
}

func TestKeyChangesEncryptionV2(t *testing.T) {
	msg := "Very secure message"
	key1 := "12345678901234567890123456789012"
	key2 := "21098765432109876543210987654321"
	iv, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted1, nonce1, err := EncryptV2(msg, iv, key1)
	if err != nil {
		t.Fatal(err)
	}
	encrypted2, nonce2, err := EncryptV2(msg, iv, key2)
	if err != nil {
		t.Fatal(err)
	}

	if encrypted1 == encrypted2 {
		t.Error("different ivs should return different strings")
	}

	if bytes.Equal(nonce1, nonce2) {
		t.Error("nonces should never be the same")
	}
}

func TestRandStringGeneration(t *testing.T) {
	randstrings := []string{}

	for i := 0; i < 1000000; i++ {
		randstrings = append(randstrings, RandStr(10))
	}
	dict := make(map[string]bool)
	duplicatestrings := []string{}

	for _, randstring := range randstrings {
		if _, value := dict[randstring]; value {
			dict[randstring] = true
			duplicatestrings = append(duplicatestrings, randstring)
		}
	}

	if len(duplicatestrings) != 0 {
		t.Error("One or more strings were generated with the same value more than once: ", duplicatestrings)
	}

}

func TestRandStringDistribution(t *testing.T) {
	dict := make(map[string]int)
	for i := 0; i < 1000000; i++ {
		randstring := RandStr(1)
		dict[randstring]++
	}

	min := 1000000
	max := 0
	for _, value := range dict {
		if value > max {
			max = value
		}
		if value < min {
			min = value
		}
	}

	if float32(min)/float32(max) < float32(.94) {
		t.Error("The Deviation of random characters is too high", float32(min)/float32(max), float32(.95))
	}
}

func TestMigrateEncryption(t *testing.T) {
	msg := "Very secure message"
	key := "12345678901234567890123456789012"
	iv, err := generateIv(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}

	encrypted, _ := EncryptV1(msg, key, iv)

	if encrypted == msg {
		t.Error("encrypted and original can't be the same")
	}

	decrypted, _ := DecryptV1(encrypted, key, iv)

	if decrypted != msg {
		t.Error("decrypted should be the same as the original")
	}

	encrypted, nonce, err := EncryptV2(msg, iv, key)
	if err != nil {
		t.Fatal(err)
	}

	if encrypted == msg {
		t.Error("encrypted and original can't be the same")
	}

	decrypted, err = DecryptV2(encrypted, iv, nonce, key)
	if err != nil {
		t.Fatal(err)
	}

	if decrypted != msg {
		t.Error("decrypted should be the same as the original")
	}
}

func TestDecryptCredential(t *testing.T) {
	msg := "Very secure message"
	key := "12345678901234567890123456789012"
	salt, err := GenerateSalt(aes.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	iv, err := decodeIv(salt)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("decrypting v1 credential with v2 encryption fails", func(t *testing.T) {
		encrypted, _ := EncryptV1(msg, key, iv)

		if encrypted == msg {
			t.Error("encrypted and original can't be the same")
		}

		defer func() {
			if r := recover(); r == nil {
				t.Errorf("expected panic, but code did not panic")
			}
		}()

		// functino is expected to panic, no error check is necessary
		// nolint:errcheck
		DecryptCredential(EncryptionV2, salt, msg, key, nil)
	})

	t.Run("decrypting v2 credential with v2 encryption succeeds", func(t *testing.T) {
		encrypted, nonce, err := EncryptCredential(msg, salt, key)
		if err != nil {
			t.Fatal(err)
		}

		if encrypted == msg {
			t.Error("encrypted and original can't be the same")
		}

		decrypted, err := DecryptCredential(EncryptionV2, salt, encrypted, key, nonce)

		if err != nil {
			t.Fatal(err)
		}

		if decrypted != msg {
			t.Error("decrypted should be the same as the original")
		}
	})

	t.Run("decrypting v2 credential with v1 encryption fails", func(t *testing.T) {
		encrypted, nonce, err := EncryptCredential(msg, salt, key)
		if err != nil {
			t.Fatal(err)
		}

		if encrypted == msg {
			t.Error("encrypted and original can't be the same")
		}

		decrypted, err := DecryptCredential(EncryptionV1, salt, encrypted, key, nonce)

		if err != nil {
			t.Fatal(err)
		}

		if decrypted == msg {
			t.Error("decrypted should not be the same as the original")
		}
	})
}
