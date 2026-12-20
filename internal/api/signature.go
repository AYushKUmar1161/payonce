package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	SignatureHeader    = "PayOnce-Signature"
	signatureTolerance = 5 * time.Minute
)

func mac(secret string, ts int64, body []byte) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(h, "%d.", ts)
	h.Write(body)
	return h.Sum(nil)
}

// Sign produces "t=<unix seconds>,v1=<hex hmac>". The timestamp is part of what
// is signed, so a captured request cannot be replayed later.
func Sign(secret string, now time.Time, body []byte) string {
	return fmt.Sprintf("t=%d,v1=%s", now.Unix(), hex.EncodeToString(mac(secret, now.Unix(), body)))
}

func Verify(secret, header string, now time.Time, body []byte) error {
	var ts int64
	var sig []byte
	for part := range strings.SplitSeq(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		var err error
		switch k {
		case "t":
			ts, err = strconv.ParseInt(v, 10, 64)
		case "v1":
			sig, err = hex.DecodeString(v)
		}
		if err != nil {
			return errors.New("malformed signature")
		}
	}
	if !hmac.Equal(sig, mac(secret, ts, body)) {
		return errors.New("signature does not match")
	}
	if age := now.Sub(time.Unix(ts, 0)); age > signatureTolerance || age < -signatureTolerance {
		return errors.New("signature is too old")
	}
	return nil
}
