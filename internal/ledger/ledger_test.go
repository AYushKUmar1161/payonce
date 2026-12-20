package ledger

import "testing"

func TestFeeRoundsHalfUp(t *testing.T) {
	for amount, want := range map[int64]int64{1: 0, 24: 0, 25: 1, 100: 2, 12_345: 247, 12_375: 248, MaxAmount: 2_000_000_000} {
		if got := Fee(amount); got != want {
			t.Errorf("Fee(%d) = %d, want %d", amount, got, want)
		}
	}
}

func TestValidate(t *testing.T) {
	good := Event{ID: "e", Kind: Refunded, PaymentID: "p", RefundID: "r", MerchantID: "m", Amount: 1, Currency: "INR"}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, break_ := range map[string]func(*Event){
		"no id":            func(e *Event) { e.ID = "" },
		"no refund id":     func(e *Event) { e.RefundID = "" },
		"zero amount":      func(e *Event) { e.Amount = 0 },
		"negative amount":  func(e *Event) { e.Amount = -5 },
		"huge amount":      func(e *Event) { e.Amount = MaxAmount + 1 },
		"another currency": func(e *Event) { e.Currency = "USD" },
		"unknown type":     func(e *Event) { e.Kind = "payment.exploded" },
	} {
		e := good
		break_(&e)
		if e.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
