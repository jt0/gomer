package crypto_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kms"

	"github.com/jt0/gomer/crypto"
)

// fakeKms serves GenerateDataKey and Decrypt, counting the calls to each.
type fakeKms struct {
	mu    sync.Mutex
	keys  map[string][]byte // plaintext data keys by ciphertext blob
	calls map[string]int    // by operation
}

func (f *fakeKms) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var in struct{ CiphertextBlob []byte }
	_ = json.NewDecoder(r.Body).Decode(&in)

	f.mu.Lock()
	defer f.mu.Unlock()
	operation := r.Header.Get("X-Amz-Target")
	f.calls[operation]++

	var out struct {
		CiphertextBlob []byte `json:",omitempty"`
		KeyId          string
		Plaintext      []byte
	}
	out.KeyId = "test-key"
	switch operation {
	case "TrentService.GenerateDataKey":
		out.Plaintext = make([]byte, 32)
		_, _ = rand.Read(out.Plaintext)
		out.CiphertextBlob = []byte("blob-" + strconv.Itoa(len(f.keys)))
		f.keys[string(out.CiphertextBlob)] = out.Plaintext
	case "TrentService.Decrypt":
		out.Plaintext = f.keys[string(in.CiphertextBlob)]
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	_ = json.NewEncoder(w).Encode(out)
}

func newFakeKms(t *testing.T) (*fakeKms, crypto.Cipher) {
	t.Helper()
	f := &fakeKms{keys: map[string][]byte{}, calls: map[string]int{}}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)

	client := kms.New(kms.Options{
		Region:       "us-east-1",
		BaseEndpoint: new(server.URL),
		Credentials:  aws.AnonymousCredentials{},
	})
	return f, crypto.Cipher{Encrypter: crypto.KmsDataKeyEncrypter(client, "test-key"), Decrypter: crypto.KmsDataKeyDecrypter(client)}
}

func TestKmsDataKey_calls(t *testing.T) {
	tests := []struct {
		name              string
		encryptionContext map[string]string
		wantGenerate      int
		wantDecrypt       int
	}{
		{"no encryption context reuses one data key", nil, 1, 1},
		{"encryption context gets a data key per message", map[string]string{"k": "v"}, 3, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, cipher := newFakeKms(t)
			ctx := context.Background()

			messages := []string{"one", "two", "three"}
			var encrypted [][]byte
			for _, m := range messages {
				e, ge := cipher.Encrypt(ctx, []byte(m), tt.encryptionContext)
				if ge != nil {
					t.Fatalf("Encrypt(%q) = %v", m, ge)
				}
				encrypted = append(encrypted, e)
			}
			for i, e := range encrypted {
				if got, ge := cipher.Decrypt(ctx, e, tt.encryptionContext); ge != nil {
					t.Fatalf("Decrypt() = %v", ge)
				} else if string(got) != messages[i] {
					t.Errorf("Decrypt() = %q, want %q", got, messages[i])
				}
			}

			if got := f.calls["TrentService.GenerateDataKey"]; got != tt.wantGenerate {
				t.Errorf("GenerateDataKey calls = %d, want %d", got, tt.wantGenerate)
			}
			if got := f.calls["TrentService.Decrypt"]; got != tt.wantDecrypt {
				t.Errorf("Decrypt calls = %d, want %d", got, tt.wantDecrypt)
			}
		})
	}
}
