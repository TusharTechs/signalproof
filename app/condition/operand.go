package condition

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"signalproof/app/indicator"
)

// Env supplies operand values at the moment of evaluation: a stream tick or a daily candle.
// ok=false means the value is unknown (indicator not warmed up, field path missing);
// every comparison involving an unknown value is false.
type Env interface {
	Price() (float64, bool)
	Indicator(spec indicator.Spec) (float64, bool)
	Field(path string) (float64, bool)
}

// Operand is one side of a comparison.
type Operand interface {
	// Label names the operand in alert values, e.g. "price" or "rsi(5min,14)".
	Label() string
	// Interval is the candle interval the operand depends on, "" if none.
	Interval() string
	Resolve(env Env) (float64, bool)
}

// IndicatorOperand is implemented by operands that need an indicator series fed.
type IndicatorOperand interface {
	Spec() indicator.Spec
}

// FieldOperand is implemented by operands that read fundamentals.
type FieldOperand interface {
	Path() string
}

// operandParsers is the single place where operand kinds are registered.
// Adding an operand means adding one parser here.
var operandParsers = map[string]func(raw json.RawMessage) (Operand, error){
	"value":     parseValue,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
}

func operandKinds() string {
	kinds := make([]string, 0, len(operandParsers))
	for k := range operandParsers {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	return strings.Join(kinds, ", ")
}

func parseOperand(raw json.RawMessage) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("must be an object with exactly one of: %s", operandKinds())
	}
	if len(obj) != 1 {
		return nil, fmt.Errorf("must have exactly one key, one of: %s", operandKinds())
	}
	for kind, body := range obj {
		parse, ok := operandParsers[kind]
		if !ok {
			return nil, fmt.Errorf("unknown operand %q, expected one of: %s", kind, operandKinds())
		}
		return parse(body)
	}
	return nil, nil // unreachable
}

type valueOperand struct{ v float64 }

func parseValue(raw json.RawMessage) (Operand, error) {
	var v float64
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf(`"value" must be a number, e.g. {"value": 1.085}`)
	}
	return valueOperand{v}, nil
}

func (o valueOperand) Label() string               { return fmt.Sprintf("value(%g)", o.v) }
func (o valueOperand) Interval() string            { return "" }
func (o valueOperand) Resolve(Env) (float64, bool) { return o.v, true }
func (o valueOperand) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]float64{"value": o.v})
}

type priceOperand struct{}

func parsePrice(raw json.RawMessage) (Operand, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf(`"price" must be an empty object: {"price": {}}`)
	}
	if len(obj) != 0 {
		return nil, fmt.Errorf(`"price" takes no parameters: {"price": {}}`)
	}
	return priceOperand{}, nil
}

func (priceOperand) Label() string                   { return "price" }
func (priceOperand) Interval() string                { return "" }
func (priceOperand) Resolve(env Env) (float64, bool) { return env.Price() }

type indicatorOperand struct{ spec indicator.Spec }

func parseIndicator(raw json.RawMessage) (Operand, error) {
	spec, err := indicator.ParseSpec(raw)
	if err != nil {
		return nil, err
	}
	return indicatorOperand{spec}, nil
}

func (o indicatorOperand) Label() string                   { return o.spec.Label() }
func (o indicatorOperand) Interval() string                { return o.spec.Interval }
func (o indicatorOperand) Resolve(env Env) (float64, bool) { return env.Indicator(o.spec) }
func (o indicatorOperand) Spec() indicator.Spec            { return o.spec }

type fieldOperand struct{ path string }

func parseField(raw json.RawMessage) (Operand, error) {
	var p string
	if err := json.Unmarshal(raw, &p); err != nil || strings.TrimSpace(p) == "" {
		return nil, fmt.Errorf(`"field" must be a path string like "statistics.valuations_metrics.trailing_pe"`)
	}
	parts := strings.Split(p, ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf(`"field" path %q must start with an endpoint and a key, e.g. "earnings.earnings.0.surprise_prc"`, p)
	}
	for _, s := range parts {
		if s == "" {
			return nil, fmt.Errorf(`"field" path %q has an empty segment`, p)
		}
	}
	return fieldOperand{p}, nil
}

func (o fieldOperand) Label() string                   { return o.path }
func (o fieldOperand) Interval() string                { return "1day" }
func (o fieldOperand) Resolve(env Env) (float64, bool) { return env.Field(o.path) }
func (o fieldOperand) Path() string                    { return o.path }
