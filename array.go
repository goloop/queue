package queue

import (
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Array values are bound parameters. Quote every text element, including
// the empty string and the literal "NULL". A bare NULL encodes SQL null.
func appendElement[T ~string | ~[]byte](dst []byte, value T) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(value); i++ {
		if value[i] == '"' || value[i] == '\\' {
			dst = append(dst, value[start:i]...)
			dst = append(dst, '\\')
			start = i
		}
	}
	dst = append(dst, value[start:]...)
	return append(dst, '"')
}

func textArray(values []string) string {
	if len(values) == 0 {
		return "{}"
	}
	b := []byte{'{'}
	for i, value := range values {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendElement(b, value)
	}
	return string(append(b, '}'))
}

func appendKey(b, key []byte) []byte {
	if key == nil {
		return append(b, "NULL"...)
	}
	// The array parser consumes one backslash before bytea sees \x.
	b = append(b, `"\\x`...)
	b = hex.AppendEncode(b, key)
	return append(b, '"')
}

func appendTime(b []byte, t time.Time) []byte {
	if t.IsZero() {
		return append(b, "NULL"...)
	}
	return t.UTC().AppendFormat(b, time.RFC3339Nano)
}

// State names have already been checked against the closed set of states.
func reservationStates(u *UniqueOptions) string {
	if u == nil {
		return "{}"
	}
	if len(u.States) == 0 {
		return "{pending,available,scheduled,running,retryable,completed}"
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, s := range u.States {
		if i != 0 {
			b.WriteByte(',')
		}
		b.WriteString(string(s))
	}
	b.WriteByte('}')
	return b.String()
}

const (
	chunkRows  = 2048
	chunkBytes = 2 << 20
)

// The columns correspond to the parameters in batchInput. States can
// use a single text[] parameter instead of a nested literal for each row.
type columns [14][]byte

func (a *columns) add(r *insertRow, shared bool) {
	j := r.job
	o := &j.opts
	a[0] = appendElement(a[0], j.kind)
	a[1] = appendElement(a[1], o.Queue)
	a[2] = appendElement(a[2], j.args)
	a[3] = appendElement(a[3], o.Metadata)
	a[4] = appendElement(a[4], textArray(o.Tags))
	a[5] = strconv.AppendBool(a[5], o.Pending)
	a[6] = strconv.AppendInt(a[6], int64(o.Priority), 10)
	a[7] = strconv.AppendInt(a[7], int64(o.MaxAttempts), 10)
	a[8] = strconv.AppendInt(a[8], timeoutMillis(o.Timeout), 10)
	a[9] = appendTime(a[9], o.ScheduledAt)
	a[10] = appendKey(a[10], r.key)
	if r.until == nil {
		a[11] = append(a[11], "NULL"...)
	} else {
		a[11] = appendTime(a[11], *r.until)
	}
	if r.id != 0 {
		a[12] = strconv.AppendInt(a[12], r.id, 10)
	}
	if !shared {
		a[13] = appendElement(a[13], r.states)
	}
}

// Keep the encoded parameter arrays within the byte budget. A job larger
// than the budget travels alone. Never split a JSON or array value.
func (b *insertion) pack(rows []insertRow, channel string) (int, []any) {
	n := min(len(rows), chunkRows)
	args := make([]any, 16, 17)
	base := 0
	if b.now != nil {
		stamp := b.now.UTC().Format(time.RFC3339Nano)
		args[15] = stamp
		base = len(stamp)
	}
	if channel != "" && b.count == 0 {
		args = append(args, channel)
		base += len(channel)
	}
	shared := true
	for i := 1; i < n; i++ {
		if rows[i].states != rows[0].states {
			shared = false
			break
		}
	}
	var a columns
	if shared {
		base += len(rows[0].states)
		args[14] = rows[0].states
	}
	for i := 0; i < n; i++ {
		prev := a
		for k := range a {
			if len(a[k]) > 0 {
				a[k] = append(a[k], ',')
			}
		}
		a.add(&rows[i], shared)
		size := base
		for k := range a {
			if len(a[k]) > 0 {
				size += 2 + len(a[k])
			}
		}
		if size > chunkBytes {
			if i == 0 {
				n = 1
			} else {
				n, a = i, prev
			}
			break
		}
		// Use the first encoded row as a bounded allocation hint. The
		// actual lengths above still decide where to split the batch.
		if i == 0 && n > 1 {
			for k := range a {
				if width := len(a[k]); width > 0 {
					a[k] = slices.Grow(a[k], (n-1)*min(width+4, 128))
				}
			}
		}
	}
	for i, col := range a {
		if len(col) != 0 {
			args[i] = "{" + string(col) + "}"
		}
	}
	return n, args
}
