package queue

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/goloop/queue/internal/jsonvalue"
)

func (u UniqueOptions) validate() error {
	if u.Period < 0 || u.Period%time.Microsecond != 0 {
		return errors.New("queue: uniqueness period must be a non-negative whole number of microseconds")
	}
	for i, field := range u.Fields {
		if field == "" || !validText(field) || slices.Contains(u.Fields[:i], field) {
			return errors.New("queue: invalid or repeated unique field")
		}
	}
	if len(u.States) == 0 {
		return nil
	}
	for _, state := range activeStates {
		if !slices.Contains(u.States, state) {
			return fmt.Errorf("queue: unique states must include %s", state)
		}
	}
	for i, state := range u.States {
		if !slices.Contains(allStates, state) || slices.Contains(u.States[:i], state) {
			return errors.New("queue: invalid or repeated unique state")
		}
	}
	return nil
}

// A versioned JSON envelope separates the components and identifies the
// selection mode. The reservation policy itself is a property of the row.
type uniqueIdentity struct {
	Version int
	Kind    string
	Queue   string
	Mode    string
	Payload any
	Micros  int64
	Bucket  int64
}

func makeIdentity(kind, queue string, data []byte, u UniqueOptions) (*uniqueIdentity, error) {
	key := &uniqueIdentity{Version: 1, Kind: kind, Micros: u.Period.Microseconds()}
	if u.ByQueue {
		key.Queue = queue
	}
	if !u.ByArgs && len(u.Fields) == 0 {
		return key, nil
	}

	payload, err := jsonvalue.Decode(data)
	if err != nil {
		return nil, err
	}
	key.Payload = payload
	key.Mode = "all"
	if len(u.Fields) > 0 {
		obj, ok := key.Payload.(map[string]any)
		if !ok {
			return nil, errors.New("queue: unique fields require an object")
		}
		selected := make(map[string]any, len(u.Fields))
		for _, name := range u.Fields {
			v, ok := obj[name]
			if !ok {
				return nil, fmt.Errorf("queue: missing unique field %q", name)
			}
			selected[name] = v
		}
		key.Payload, key.Mode = selected, "fields"
	}
	return key, nil
}

func (key uniqueIdentity) digest(at time.Time) ([]byte, *time.Time, error) {
	var until *time.Time
	if key.Micros > 0 {
		us := at.UnixMicro()
		key.Bucket = us / key.Micros
		if us%key.Micros < 0 {
			key.Bucket--
		}
		end := time.UnixMicro((key.Bucket + 1) * key.Micros).UTC()
		until = &end
	}
	encoded, err := json.Marshal(key)
	if err != nil {
		return nil, nil, err
	}
	digest := sha256.Sum256(encoded)
	return digest[:], until, nil
}
