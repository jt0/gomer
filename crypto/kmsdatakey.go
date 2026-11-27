package crypto

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"

	"github.com/jt0/gomer/gomerr"
)

const (
	encryptedEncodingFormatVersion     = 1
	encryptedEncodingFormatVersionByte = byte(encryptedEncodingFormatVersion)

	// A data key is reused for at most this long, and for far fewer messages than AES-GCM's 2^32 limit for random nonces.
	dataKeyMaxAge  = 5 * time.Minute
	dataKeyMaxUses = 1 << 20

	decryptedKeysMax = 64
)

// kmsDataKeyEncrypter reuses one data key for encryptions with no encryption context, within dataKeyMaxAge and
// dataKeyMaxUses. Each encryption with a context gets its own data key.
type kmsDataKeyEncrypter struct {
	mu      sync.Mutex
	kms     *kms.Client
	keyId   string
	dataKey *kms.GenerateDataKeyOutput // guarded by mu
	expires time.Time                  // guarded by mu
	uses    int                        // guarded by mu
}

func KmsDataKeyEncrypter(kmsClient *kms.Client, keyId string) Encrypter {
	// TODO: add support for asymmetric keys
	// TODO: get key info to determine KeySpec length
	return &kmsDataKeyEncrypter{
		kms:   kmsClient,
		keyId: keyId,
	}
}

// Encrypt returns the decrypted form of the encrypted content given the optional encryptionContext. If
//
//	gomerr.NotFoundError:
//	    The Encrypter keyId isn't found within KMS
//	gomerr.BadValueError:
//	    The KMS key is in an invalid state
//	gomerr.InternalError:
//	    A problem with the underlying crypto libraries
//	gomerr.DependencyError:
//	    An unexpected error occurred calling KMS
//
// TODO: add support for grant tokens?
func (k *kmsDataKeyEncrypter) Encrypt(ctx context.Context, plaintext []byte, encryptionContext map[string]string) ([]byte, gomerr.Gomerr) {
	dataKey, ge := k.dataKeyFor(ctx, encryptionContext)
	if ge != nil {
		return nil, ge
	}

	encrypted, nonce, ge := encrypt(dataKey.Plaintext, plaintext)
	if ge != nil {
		return nil, ge
	}

	return encode(encrypted, nonce, dataKey.CiphertextBlob), nil
}

// dataKeyFor returns the cached data key when encryptionContext is empty and the key is still within its limits, and
// a new one otherwise.
func (k *kmsDataKeyEncrypter) dataKeyFor(ctx context.Context, encryptionContext map[string]string) (*kms.GenerateDataKeyOutput, gomerr.Gomerr) {
	if len(encryptionContext) == 0 {
		k.mu.Lock()
		if k.dataKey != nil && k.uses < dataKeyMaxUses && time.Now().Before(k.expires) {
			k.uses++
			dataKey := k.dataKey
			k.mu.Unlock()
			return dataKey, nil
		}
		k.mu.Unlock()
	}

	input := &kms.GenerateDataKeyInput{
		KeyId:             &k.keyId,
		EncryptionContext: encryptionContext,
		KeySpec:           types.DataKeySpecAes256,
	}

	dataKey, err := k.kms.GenerateDataKey(ctx, input)
	if err != nil {
		var notFoundErr *types.NotFoundException
		if errors.As(err, &notFoundErr) {
			return nil, gomerr.NotFound("kms.KeyId", *input.KeyId).Wrap(err)
		}

		var disabledErr *types.DisabledException
		if errors.As(err, &disabledErr) {
			return nil, gomerr.InvalidValue("KmsKey."+*input.KeyId+".KeyState", string(types.KeyStateDisabled), string(types.KeyStateEnabled)).Wrap(err)
		}

		var invalidStateErr *types.KMSInvalidStateException
		if errors.As(err, &invalidStateErr) {
			return nil, gomerr.InvalidValue("KmsKey."+*input.KeyId+".KeyState", "<unavailable>", string(types.KeyStateEnabled)).Wrap(err)
		}

		var invalidKeyUsageErr *types.InvalidKeyUsageException
		if errors.As(err, &invalidKeyUsageErr) {
			return nil, gomerr.InvalidValue("KmsKey."+*input.KeyId+".KeyUsage", "<unavailable>", string(types.KeyUsageTypeEncryptDecrypt)).Wrap(err)
		}

		return nil, gomerr.Dependency("KMS", input).Wrap(err)
	}

	if len(encryptionContext) == 0 {
		k.mu.Lock()
		k.dataKey, k.expires, k.uses = dataKey, time.Now().Add(dataKeyMaxAge), 1
		k.mu.Unlock()
	}

	return dataKey, nil
}

func encrypt(key, plaintext []byte) (encrypted []byte, nonce []byte, ge gomerr.Gomerr) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, gomerr.Internal("aes.NewCipher").Wrap(err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, gomerr.Internal("cipher.NewGCM").Wrap(err)
	}

	nonce = make([]byte, aead.NonceSize())
	_, _ = io.ReadFull(rand.Reader, nonce)

	return aead.Seal(plaintext[:0], nonce, plaintext, nil), nonce, nil
}

func encode(ciphertext, nonce, ciphertextBlob []byte) []byte {
	writer := new(bytes.Buffer)

	writer.WriteByte(encryptedEncodingFormatVersionByte)

	_ = binary.Write(writer, binary.LittleEndian, uint16(len(ciphertext)))
	writer.Write(ciphertext)

	_ = binary.Write(writer, binary.LittleEndian, uint16(len(ciphertextBlob)))
	writer.Write(ciphertextBlob)

	_ = binary.Write(writer, binary.LittleEndian, uint16(len(nonce)))
	writer.Write(nonce)

	return writer.Bytes()
}

// kmsDataKeyDecrypter keeps the data keys it decrypts with no encryption context, up to decryptedKeysMax of them for
// dataKeyMaxAge each, so content encrypted under a reused data key needs one KMS call.
type kmsDataKeyDecrypter struct {
	mu   sync.Mutex
	kms  *kms.Client
	keys map[string]decryptedKey // by ciphertext blob; guarded by mu
}

type decryptedKey struct {
	plaintext []byte
	expires   time.Time
}

func KmsDataKeyDecrypter(kmsClient *kms.Client) Decrypter {
	return &kmsDataKeyDecrypter{
		kms:  kmsClient,
		keys: make(map[string]decryptedKey),
	}
}

// Decrypt returns the decrypted form of the encrypted content given the optional encryptionContext.
//
//	gomerr.UnmarshalError:
//	    There is a problem reading the the encoded data
//	gomerr.BadValueError (type = Invalid):
//	    The encryption context did not match the encrypted data, or the encrypted data is corrupted, or the KMS
//	    key is in an invalid state
//	gomerr.InternalError:
//	    A problem with the underlying crypto libraries
//	gomerr.DependencyError:
//	    An unexpected error occurred calling KMS
//
// Decrypt returns the same data (and errors) as DecryptWithContext using just the Background context.
// TODO: add support for grant tokens?
func (k *kmsDataKeyDecrypter) Decrypt(ctx context.Context, encrypted []byte, encryptionContext map[string]string) ([]byte, gomerr.Gomerr) {
	ciphertext, ciphertextBlob, nonce, ge := k.decode(encrypted)
	if ge != nil {
		return nil, ge
	}

	cacheable := len(encryptionContext) == 0
	if cacheable {
		k.mu.Lock()
		key, ok := k.keys[string(ciphertextBlob)]
		k.mu.Unlock()
		if ok && time.Now().Before(key.expires) {
			return k.decrypt(key.plaintext, ciphertext, nonce)
		}
	}

	input := &kms.DecryptInput{
		CiphertextBlob:    ciphertextBlob,
		EncryptionContext: encryptionContext,
	}

	dataKey, err := k.kms.Decrypt(ctx, input)
	if err != nil {
		var invalidCiphertextErr *types.InvalidCiphertextException
		if errors.As(err, &invalidCiphertextErr) {
			return nil, gomerr.InvalidValue("ciphertext", input, nil).Wrap(err)
		}

		var disabledErr *types.DisabledException
		if errors.As(err, &disabledErr) {
			return nil, gomerr.InvalidValue("KmsKey.KeyState", string(types.KeyStateDisabled), string(types.KeyStateEnabled)).Wrap(err)
		}

		var invalidStateErr *types.KMSInvalidStateException
		if errors.As(err, &invalidStateErr) {
			return nil, gomerr.InvalidValue("KmsKey.KeyState", "<unavailable>", string(types.KeyStateEnabled)).Wrap(err)
		}

		var invalidKeyUsageErr *types.InvalidKeyUsageException
		if errors.As(err, &invalidKeyUsageErr) {
			return nil, gomerr.InvalidValue("KmsKey.KeyUsage", "<unavailable>", string(types.KeyUsageTypeEncryptDecrypt)).Wrap(err)
		}

		return nil, gomerr.Dependency("Kms", input).Wrap(err)
	}

	if cacheable {
		now := time.Now()
		k.mu.Lock()
		if len(k.keys) >= decryptedKeysMax {
			maps.DeleteFunc(k.keys, func(_ string, key decryptedKey) bool { return !now.Before(key.expires) })
			if len(k.keys) >= decryptedKeysMax {
				clear(k.keys)
			}
		}
		k.keys[string(ciphertextBlob)] = decryptedKey{plaintext: dataKey.Plaintext, expires: now.Add(dataKeyMaxAge)}
		k.mu.Unlock()
	}

	return k.decrypt(dataKey.Plaintext, ciphertext, nonce)
}

// decode extracts the previously encoded values for ciphertext, ciphertextBlob, and nonce. Possible errors:
//
//	gomerr.Unmarshal:
//	    There is a problem reading the the encoded data
func (k *kmsDataKeyDecrypter) decode(encoded []byte) (ciphertext []byte, ciphertextBlob []byte, nonce []byte, ge gomerr.Gomerr) {
	reader := bytes.NewBuffer(encoded)

	// Only one version to check so far...
	if version, _ := reader.ReadByte(); version != encryptedEncodingFormatVersion {
		return nil, nil, nil, gomerr.Unmarshal("encoded", reader, version).Wrap(ge)
	}

	var length uint16
	_ = binary.Read(reader, binary.LittleEndian, &length)
	ciphertext = make([]byte, length)
	if n, err := reader.Read(ciphertext); err != nil || n != int(length) {
		return nil, nil, nil, gomerr.Unmarshal("ciphertext", reader, ciphertext).Wrap(err)
	}

	_ = binary.Read(reader, binary.LittleEndian, &length)
	ciphertextBlob = make([]byte, length)
	if n, err := reader.Read(ciphertextBlob); err != nil || n != int(length) {
		return nil, nil, nil, gomerr.Unmarshal("ciphertextBlob", reader, ciphertextBlob).Wrap(err)
	}

	_ = binary.Read(reader, binary.LittleEndian, &length)
	nonce = make([]byte, length)
	if n, err := reader.Read(nonce); err != nil || n != int(length) {
		return nil, nil, nil, gomerr.Unmarshal("nonce", reader, nonce).Wrap(err)
	}

	return
}

// decrypt performs the ciphertext decryption using the provided key and nonce. The response contains the decrypted
// value or:
//
//	gomerr.Internal:
//	    An error wrapping the underlying Go crypto error.
func (k *kmsDataKeyDecrypter) decrypt(key []byte, ciphertext []byte, nonce []byte) ([]byte, gomerr.Gomerr) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, gomerr.Internal("aes.NewCipher").Wrap(err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, gomerr.Internal("cipher.NewGCM").Wrap(err)
	}

	plaintext, err := aead.Open(ciphertext[:0], nonce, ciphertext, nil)
	if err != nil {
		return nil, gomerr.Internal("aead.Open").Wrap(err)
	}

	return plaintext, nil
}
