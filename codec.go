// Wire codec: expands the "$t" tagged-value JSON encoding used by the
// CodeBuddy Agents Web channel (undef/num/date/u8/map/set/err/obj).
package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

const tagKey = "$t"
const maxDepth = 256

type Undef struct{}

func (Undef) MarshalJSON() ([]byte, error) { return []byte(`{"$t":"undef"}`), nil }

var errBadWire = errors.New("malformed wire value")

// Decode expands tagged values into Go values.
func Decode(v any) any { return decodeVal(v, 0) }

func decodeVal(v any, depth int) any {
	if depth > maxDepth {
		return fmt.Errorf("value nested too deeply")
	}
	switch t := v.(type) {
	case map[string]any:
		tag, has := t[tagKey]
		if !has {
			out := make(map[string]any, len(t))
			for k, val := range t {
				out[k] = decodeVal(val, depth+1)
			}
			return out
		}
		ts, _ := tag.(string)
		val := t["v"]
		switch ts {
		case "undef":
			return nil
		case "num":
			s, _ := val.(string)
			f, err := parseFloat(s)
			if err != nil {
				return errBadWire
			}
			return f
		case "date":
			f, ok := val.(float64)
			if !ok {
				return errBadWire
			}
			return time.UnixMilli(int64(f))
		case "u8":
			s, ok := val.(string)
			if !ok {
				return errBadWire
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return errBadWire
			}
			return b
		case "map":
			arr, ok := val.([]any)
			if !ok {
				return errBadWire
			}
			m := make(map[string]any, len(arr))
			for _, e := range arr {
				pair, ok := e.([]any)
				if !ok || len(pair) != 2 {
					return errBadWire
				}
				k, ok := decodeVal(pair[0], depth+1).(string)
				if !ok {
					return errBadWire
				}
				m[k] = decodeVal(pair[1], depth+1)
			}
			return m
		case "set":
			arr, ok := val.([]any)
			if !ok {
				return errBadWire
			}
			out := make([]any, 0, len(arr))
			for _, e := range arr {
				out = append(out, decodeVal(e, depth+1))
			}
			return out
		case "err":
			m, _ := val.(map[string]any)
			name, _ := m["name"].(string)
			msg, _ := m["message"].(string)
			if name == "" {
				name = "Error"
			}
			return errors.New(name + ": " + msg)
		case "obj":
			m, ok := val.(map[string]any)
			if !ok {
				return errBadWire
			}
			out := make(map[string]any, len(m))
			for k, item := range m {
				out[k] = decodeVal(item, depth+1)
			}
			return out
		default:
			return errBadWire
		}
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = decodeVal(e, depth+1)
		}
		return out
	default:
		return v
	}
}

func parseFloat(s string) (float64, error) {
	if s == "Infinity" {
		return math.Inf(1), nil
	}
	if s == "-Infinity" {
		return math.Inf(-1), nil
	}
	if s == "NaN" {
		return math.NaN(), nil
	}
	var f float64
	_, err := fmt.Sscanf(s, "%g", &f)
	return f, err
}

// AsString extracts a string from a decoded value if possible.
func AsString(v any) (string, bool) {
	s, ok := v.(string)
	return s, ok
}

// JSONString renders a value as compact JSON for display.
func JSONString(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(b)
}
