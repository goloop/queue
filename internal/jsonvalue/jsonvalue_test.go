package jsonvalue

import (
	"encoding/json"
	"testing"
)

func TestExactDecimal(t *testing.T) {
	for _, input := range []string{
		`{"z": [0.1e-6, -0, 9007199254740993],"a":true}`,
		`{"a":true, "z":[0.0000001, 0.000, 9007199254740993.000]}`,
	} {
		v, err := Decode([]byte(input))
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(v)
		if err != nil || string(got) != `{"a":true,"z":[1e-7,0,9007199254740993e0]}` {
			t.Fatal(string(got), err)
		}
	}
	for _, input := range []string{"1 2", "1e999999999999", "[", "-"} {
		if _, err := Decode([]byte(input)); err == nil {
			t.Fatal(input)
		}
	}
}
