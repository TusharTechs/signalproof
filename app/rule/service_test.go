package rule

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"signalproof/app/condition"
)

const priceGT = `{"left":{"price":{}},"op":"gt","right":{"value":1}}`

func req(t *testing.T, js string) CreateRequest {
	t.Helper()
	var r CreateRequest
	if err := json.Unmarshal([]byte(js), &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestValidateRejectsWithAReasonToFix(t *testing.T) {
	many := `"S0"` + strings.Repeat(`,"S"`, MaxSymbols)
	for _, c := range []struct{ user, body, want string }{
		{"", `{"symbols":["AAPL"],"condition":` + priceGT + `}`, "user_id"},
		{"u", `{"condition":` + priceGT + `}`, `"symbols" must be a non-empty array`},
		{"u", `{"symbols":[` + many + `],"condition":` + priceGT + `}`, "at most"},
		{"u", `{"symbols":["AAPL", "EUR USD"],"condition":` + priceGT + `}`, "symbols[1]"},
		{"u", `{"symbols":["AAPL"],"name":"` + strings.Repeat("x", 201) + `","condition":` + priceGT + `}`, `"name"`},
		{"u", `{"symbols":["AAPL"],"condition":{"any":[` + priceGT + `,{"left":{"price":{}},"op":"between"}]}}`, "condition.any[1]"},
	} {
		_, err := Validate(c.user, req(t, c.body))
		var ve *ValidationError
		if !errors.As(err, &ve) || !strings.Contains(ve.Msg, c.want) {
			t.Errorf("Validate(%.60s) = %v, want a validation error mentioning %q", c.body, err, c.want)
		}
	}
}

func TestValidateNormalizes(t *testing.T) {
	r, err := Validate("u", req(t, `{"symbols":[" AAPL ","AAPL","MSFT"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(r.Symbols, ",") != "AAPL,MSFT" {
		t.Errorf("symbols = %v, want trimmed and deduplicated", r.Symbols)
	}
	if r.Name != "Untitled rule" || r.Mode != condition.ModeDaily {
		t.Errorf("name %q mode %s, want a default name and daily mode", r.Name, r.Mode)
	}
}
