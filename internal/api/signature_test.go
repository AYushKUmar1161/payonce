package api

import (
	"testing"
	"time"
)

func TestSignature(t *testing.T) {
	now, body := time.Unix(1_800_000_000, 0), []byte(`{"a":1}`)
	sig := Sign("secret", now, body)
	if err := Verify("secret", sig, now.Add(time.Minute), body); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"other secret": Verify("other", sig, now, body),
		"changed body": Verify("secret", sig, now, []byte(`{"a":2}`)),
		"replayed":     Verify("secret", sig, now.Add(6*time.Minute), body),
		"from future":  Verify("secret", sig, now.Add(-6*time.Minute), body),
		"moved time":   Verify("secret", "t=1800000100,"+sig[13:], now, body),
		"empty":        Verify("secret", "", now, body),
		"garbage":      Verify("secret", "t=x,v1=zz", now, body),
	} {
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
