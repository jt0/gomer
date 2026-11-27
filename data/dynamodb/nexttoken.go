package dynamodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/jt0/gomer/crypto"
	"github.com/jt0/gomer/gomerr"
)

type nextTokenizer struct {
	cipher crypto.Cipher
}

type nextToken struct {
	QueryDigest      []byte            `json:"qd"`
	LastEvaluatedKey map[string]string `json:"lek"`
	Expiration       time.Time         `json:"exp"`
}

const NextPageToken = "NextPageToken"

// Tokenize returns the token that continues input after lastEvaluatedKey, or nil when there are no more pages.
func (t *nextTokenizer) Tokenize(ctx context.Context, input *dynamodb.QueryInput, lastEvaluatedKey map[string]types.AttributeValue) (*string, gomerr.Gomerr) {
	if lastEvaluatedKey == nil {
		return nil, nil
	}

	if t.cipher.Encrypter == nil {
		return nil, gomerr.Configuration("NextTokenCipher.Encrypter not configured")
	}

	nt := &nextToken{
		QueryDigest:      queryDigest(input),
		LastEvaluatedKey: encodeLastEvaluatedKey(lastEvaluatedKey),
		Expiration:       time.Now().UTC().Add(time.Hour * 24),
	}

	toEncrypt, err := json.Marshal(nt)
	if err != nil {
		return nil, gomerr.Marshal(NextPageToken, nt).Wrap(err)
	}

	encrypted, ge := t.cipher.Encrypt(ctx, toEncrypt, nil)
	if ge != nil {
		return nil, ge
	}

	encoded := base64.RawURLEncoding.EncodeToString(encrypted)
	return &encoded, nil
}

// Untokenize returns the exclusive start key that token holds for input, or nil when token is nil. Possible errors:
//
//	gomerr.BadValueError's Type:
//	    Expired:
//	    	If the token was generated more than 24 hours ago (a hard-coded duration)
//	    Malformed:
//	        If the token is not Base64-encoded
//	        If the token fails decryption
//	        If the token was issued for a different query
//
// See the crypto.kmsDataKeyDecrypter Decrypt operation for additional errors types.
func (t *nextTokenizer) Untokenize(ctx context.Context, token *string, input *dynamodb.QueryInput) (map[string]types.AttributeValue, gomerr.Gomerr) {
	if token == nil {
		return nil, nil
	}

	if t.cipher.Decrypter == nil {
		return nil, gomerr.Configuration("NextTokenCipher.Decrypter not configured")
	}

	encrypted, err := base64.RawURLEncoding.DecodeString(*token)
	if err != nil {
		return nil, gomerr.MalformedValue(NextPageToken, nil).Wrap(err)
	}

	toUnmarshal, ge := t.cipher.Decrypt(ctx, encrypted, nil)
	if ge != nil {
		return nil, gomerr.MalformedValue(NextPageToken, nil).Wrap(ge)
	}

	nt := &nextToken{}
	if err = json.Unmarshal(toUnmarshal, nt); err != nil {
		return nil, gomerr.MalformedValue(NextPageToken, nil).Wrap(err)
	}

	if time.Now().UTC().After(nt.Expiration) {
		return nil, gomerr.ValueExpired(NextPageToken, nt.Expiration)
	}

	if !bytes.Equal(nt.QueryDigest, queryDigest(input)) {
		return nil, gomerr.MalformedValue(NextPageToken, nil)
	}

	return decodeLastEvaluatedKey(nt.LastEvaluatedKey), nil
}

// queryDigest identifies the items a query selects: its table, index, conditions, their names and values, and its
// order. It leaves out the page size, so a caller may change it between pages.
func queryDigest(input *dynamodb.QueryInput) []byte {
	h := sha256.New()
	write := func(s string) { // length-prefixed, so no two sequences of parts write the same bytes
		_ = binary.Write(h, binary.LittleEndian, uint32(len(s)))
		h.Write([]byte(s))
	}

	write(aws.ToString(input.TableName))
	write(aws.ToString(input.IndexName))
	write(aws.ToString(input.KeyConditionExpression))
	write(aws.ToString(input.FilterExpression))
	write(strconv.FormatBool(aws.ToBool(input.ScanIndexForward)))
	for _, name := range slices.Sorted(maps.Keys(input.ExpressionAttributeNames)) {
		write(name)
		write(input.ExpressionAttributeNames[name])
	}
	for _, name := range slices.Sorted(maps.Keys(input.ExpressionAttributeValues)) {
		write(name)
		value, _ := encodeAttributeValue(input.ExpressionAttributeValues[name]) // the store builds only S and N values
		write(value)
	}

	return h.Sum(nil)
}

const (
	stringPrefix = "S:"
	numberPrefix = "N:"
)

func encodeAttributeValue(value types.AttributeValue) (string, bool) {
	switch v := value.(type) {
	case *types.AttributeValueMemberS:
		return stringPrefix + v.Value, true
	case *types.AttributeValueMemberN:
		return numberPrefix + v.Value, true
	default:
		return "", false
	}
}

func encodeLastEvaluatedKey(lastEvaluatedKey map[string]types.AttributeValue) map[string]string {
	lek := make(map[string]string, len(lastEvaluatedKey))

	for key, value := range lastEvaluatedKey {
		if encoded, ok := encodeAttributeValue(value); ok {
			lek[key] = encoded
		}
	}

	return lek
}

func decodeLastEvaluatedKey(lek map[string]string) map[string]types.AttributeValue {
	var exclusiveStartKey = make(map[string]types.AttributeValue)

	for key, value := range lek {
		if strings.HasPrefix(value, numberPrefix) {
			exclusiveStartKey[key] = &types.AttributeValueMemberN{
				Value: strings.TrimPrefix(value, numberPrefix),
			}
		} else {
			exclusiveStartKey[key] = &types.AttributeValueMemberS{
				Value: strings.TrimPrefix(value, stringPrefix),
			}
		}
	}

	return exclusiveStartKey
}
