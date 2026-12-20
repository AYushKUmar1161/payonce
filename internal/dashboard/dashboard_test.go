package dashboard

import (
	"testing"
	"time"
)

func TestButtonPressesAreSpacedOutOnlyInDemo(t *testing.T) {
	for _, demo := range []bool{true, false} {
		s := &server{demo: demo}
		if !s.mayPress() {
			t.Fatal("the first press was refused")
		}
		if got := s.mayPress(); got == demo {
			t.Errorf("demo=%v: an immediate second press returned %v", demo, got)
		}
		s.touched.Store(time.Now().Add(-demoPause).UnixNano())
		if !s.mayPress() {
			t.Error("a later press was refused")
		}
	}
}
