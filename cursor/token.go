package cursor

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"sortferry/publish"
)

type Position struct {
	Ticket string `json:"ticket"`
	Page   int    `json:"page"`
	Offset int    `json:"offset"`
	Low    string `json:"low,omitempty"`
	High   string `json:"high,omitempty"`
}

type Codec struct {
	secret []byte
}

func NewCodec(secret string) (Codec, error) {
	if len(secret) < 16 {
		return Codec{}, errors.New("cursor key needs at least 16 bytes")
	}
	return Codec{secret: []byte(secret)}, nil
}

func NewTicket() (string, error) {
	var buf [18]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return "t" + base64.RawURLEncoding.EncodeToString(buf[:]), nil
}

func (c Codec) Encode(position Position) (string, error) {
	if err := position.validate(); err != nil {
		return "", err
	}
	data, err := json.Marshal(position)
	if err != nil {
		return "", err
	}
	body := base64.RawURLEncoding.EncodeToString(data)
	return body + "." + base64.RawURLEncoding.EncodeToString(c.sign(body)), nil
}

func (c Codec) sign(body string) []byte {
	mac := hmac.New(sha256.New, c.secret)
	_, _ = mac.Write([]byte(body))
	return mac.Sum(nil)
}

func (c Codec) Decode(token string) (Position, error) {
	if len(token) > 4096 {
		return Position{}, errors.New("cursor token too long")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return Position{}, errors.New("invalid cursor token")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(signature, c.sign(parts[0])) {
		return Position{}, errors.New("invalid cursor signature")
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Position{}, errors.New("invalid cursor payload")
	}
	var position Position
	if err := json.Unmarshal(data, &position); err != nil {
		return Position{}, errors.New("invalid cursor payload")
	}
	if err := position.validate(); err != nil {
		return Position{}, err
	}
	return position, nil
}

func (p Position) validate() error {
	if !publish.ValidLabel(p.Ticket) || p.Page < 0 || p.Offset < 0 || !validRange(p.Low, p.High) {
		return errors.New("invalid cursor position")
	}
	return nil
}
