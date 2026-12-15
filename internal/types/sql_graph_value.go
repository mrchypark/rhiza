package types

import (
	"bytes"
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	commandNull byte = iota
	commandFalse
	commandTrue
	commandText
	commandBytes
	commandNumber
	commandList
	commandObject
	maxCommandNodes = 65536
	maxCommandDepth = 32
)

// Project native numbers as before UseNumber decoding. In particular,
// float32(0.1), float64(0.1) and Number("0.1") share an intent; "1e0"
// and "1" remain different. Only the numeric lexeme is stored.
func commandFloat(n float64, bits int) string {
	format := byte('f')
	abs := math.Abs(n)
	if abs != 0 && (bits == 64 && (abs < 1e-6 || abs >= 1e21) || bits == 32 && (float32(abs) < 1e-6 || float32(abs) >= 1e21)) {
		format = 'e'
	}
	return strings.Replace(strconv.FormatFloat(n, format, -1, bits), "e-0", "e-", 1)
}

func validCommandNumber(s string) bool {
	if len(s) == 0 || (s[0] != '-' && (s[0] < '0' || s[0] > '9')) || s[len(s)-1] < '0' || s[len(s)-1] > '9' {
		return false
	}
	return json.Valid([]byte(s))
}

func (w *commandWriter) numeric(s string) { w.byte(commandNumber); w.text(s) }
func (w *commandWriter) value(v any, depth int) {
	if w.err != nil || depth > maxCommandDepth || w.nodes >= maxCommandNodes {
		w.err = errCommandWire
		return
	}
	w.nodes++
	switch x := v.(type) {
	case nil:
		w.byte(commandNull)
	case bool:
		if x {
			w.byte(commandTrue)
		} else {
			w.byte(commandFalse)
		}
	case string:
		w.byte(commandText)
		// Keep the historical replacement of each malformed UTF-8 byte.
		if !utf8.ValidString(x) {
			x = string([]rune(x))
		}
		w.text(x)
	case []byte:
		w.byte(commandBytes)
		w.number(uint64(len(x)))
		w.data = append(w.data, x...)
	case json.Number:
		if !validCommandNumber(string(x)) {
			w.err = errCommandWire
			return
		}
		w.numeric(string(x))
	case int:
		w.numeric(strconv.Itoa(x))
	case int8:
		w.numeric(strconv.FormatInt(int64(x), 10))
	case int16:
		w.numeric(strconv.FormatInt(int64(x), 10))
	case int32:
		w.numeric(strconv.FormatInt(int64(x), 10))
	case int64:
		w.numeric(strconv.FormatInt(x, 10))
	case uint:
		w.numeric(strconv.FormatUint(uint64(x), 10))
	case uint8:
		w.numeric(strconv.FormatUint(uint64(x), 10))
	case uint16:
		w.numeric(strconv.FormatUint(uint64(x), 10))
	case uint32:
		w.numeric(strconv.FormatUint(uint64(x), 10))
	case uint64:
		w.numeric(strconv.FormatUint(x, 10))
	case float32:
		w.real(float64(x), 32)
	case float64:
		w.real(x, 64)
	case []any:
		if x == nil {
			w.byte(commandNull)
			return
		}
		w.byte(commandList)
		if !w.count(len(x), maxCommandNodes-w.nodes) {
			return
		}
		for _, item := range x {
			w.value(item, depth+1)
			if w.err != nil {
				return
			}
		}
	case map[string]any:
		if x == nil {
			w.byte(commandNull)
			return
		}
		w.byte(commandObject)
		w.object(x, depth)
	default:
		w.err = errCommandWire
	}
}

func (w *commandWriter) real(n float64, bits int) {
	if math.IsInf(n, 0) || math.IsNaN(n) {
		w.err = errCommandWire
		return
	}
	w.numeric(commandFloat(n, bits))
}

func (w *commandWriter) object(m map[string]any, depth int) {
	if !w.count(len(m), maxCommandNodes-w.nodes) {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		// Keys are raw bytes; replacement before ordering could merge identities.
		w.text(k)
		w.value(m[k], depth+1)
		if w.err != nil {
			return
		}
	}
}

// Reserve siblings before descending so nested lists cannot each allocate
// against the same remaining node budget.
func (r *commandReader) valueCount(limit, minBytes int) int {
	n := r.count(min(limit, maxCommandNodes-r.nodes), minBytes)
	r.nodes += n
	return n
}

func (r *commandReader) value(depth int) any {
	if r.err != nil || depth > maxCommandDepth {
		r.err = errCommandWire
		return nil
	}
	switch r.byte() {
	case commandNull:
		return nil
	case commandFalse:
		return false
	case commandTrue:
		return true
	case commandText:
		s := r.text()
		if !utf8.ValidString(s) {
			r.err = errCommandWire
		}
		return s
	case commandBytes:
		return bytes.Clone(r.raw())
	case commandNumber:
		s := r.text()
		if !validCommandNumber(s) {
			r.err = errCommandWire
		}
		return json.Number(s)
	case commandList:
		n := r.valueCount(maxCommandNodes, 1)
		values := make([]any, n)
		for i := range values {
			values[i] = r.value(depth + 1)
			if r.err != nil {
				return nil
			}
		}
		return values
	case commandObject:
		return r.object(depth)
	default:
		r.err = errCommandWire
		return nil
	}
}

func (r *commandReader) object(depth int) map[string]any {
	n := r.valueCount(maxCommandNodes, 2)
	m := make(map[string]any, n)
	var prev string
	for i := 0; i < n; i++ {
		key := r.text()
		if i != 0 && key <= prev {
			r.err = errCommandWire
			return nil
		}
		m[key] = r.value(depth + 1)
		if r.err != nil {
			return nil
		}
		prev = key
	}
	return m
}
