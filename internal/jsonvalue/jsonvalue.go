// Package jsonvalue gives reservations and test assertions the same
// representation of JSON, including exact large integers and decimals.
package jsonvalue

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Decode reads one JSON document and normalizes numbers to their exact
// decimal values. Re-encoding the result also sorts object keys.
func Decode(data []byte) (any, error) {
	if !json.Valid(data) {
		return nil, errors.New("queue: invalid JSON")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	return normalizeNumbers(v)
}

// Use a decimal coefficient and a base-ten exponent so large identifiers
// never pass through a floating point conversion.
func normalizeNumbers(value any) (any, error) {
	switch v := value.(type) {
	case json.Number:
		number := v.String()
		sign := ""
		if strings.HasPrefix(number, "-") {
			sign, number = "-", number[1:]
		}
		var exponent int64
		if i := strings.IndexAny(number, "eE"); i >= 0 {
			n, err := strconv.ParseInt(number[i+1:], 10, 32)
			if err != nil {
				return nil, fmt.Errorf("queue: invalid numeric exponent: %w", err)
			}
			exponent, number = n, number[:i]
		}
		if i := strings.IndexByte(number, '.'); i >= 0 {
			exponent -= int64(len(number) - i - 1)
			number = number[:i] + number[i+1:]
		}
		number = strings.TrimLeft(number, "0")
		if number == "" {
			return json.Number("0"), nil
		}
		digits := strings.TrimRight(number, "0")
		exponent += int64(len(number) - len(digits))
		return json.Number(sign + digits + "e" + strconv.FormatInt(exponent, 10)), nil
	case []any:
		for i, x := range v {
			n, err := normalizeNumbers(x)
			if err != nil {
				return nil, err
			}
			v[i] = n
		}
	case map[string]any:
		for k, x := range v {
			n, err := normalizeNumbers(x)
			if err != nil {
				return nil, err
			}
			v[k] = n
		}
	}
	return value, nil
}
