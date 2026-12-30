package queue

import (
	"errors"
	"math/rand/v2"
	"strings"
	"time"
)

type transition struct {
	state   State
	outcome string
	delay   time.Duration
	message string
}

// Cap the shift before applying jitter. Equal jitter keeps the exponential
// delay in [half, full] even at the cap.
func defaultRetry(j *JobRow, _ error) time.Duration {
	shift := min(12, max(1, j.Attempt)-1)
	full := min(time.Hour, time.Second<<shift)
	return full/2 + rand.N(full/2+1)
}

func (c *Client) decide(j *JobRow, result execution) (next transition) {
	if j.CancelRequestedAt != nil {
		return cancelled()
	}
	if result.err == nil {
		return transition{state: Completed, outcome: "completed"}
	}
	defer func() {
		if v := recover(); v != nil {
			err := c.panicError("error or retry callback", v, "job", j.ID, "generation", j.Generation, "kind", j.Kind)
			next = failed(j, err.Error(), defaultRetry(j, nil))
		}
	}()
	var cancel *CancelError
	var snooze *SnoozeError
	switch {
	case errors.As(result.err, &cancel):
		return transition{state: Cancelled, outcome: "cancelled", message: errorText(cancel)}
	case errors.As(result.err, &snooze) && snooze.Delay > 0:
		return transition{state: Scheduled, outcome: "snoozed", delay: snooze.Delay}
	}
	message := errorText(result.err)
	var delay time.Duration
	if j.Attempt < j.MaxAttempts {
		if result.retry != nil {
			delay = result.retry()
		} else {
			delay = c.cfg.Retry(j.clone(), result.err)
		}
	}
	return failed(j, message, delay)
}

func failed(j *JobRow, message string, delay time.Duration) transition {
	if j.Attempt >= j.MaxAttempts {
		return transition{state: Discarded, outcome: "discarded", message: message}
	}
	return transition{state: Retryable, outcome: "failed", message: message, delay: max(0, delay)}
}

func cancelled() transition { return transition{state: Cancelled, outcome: "cancelled"} }

func errorText(err error) string { return boundedText(err.Error()) }

const maxErrorBytes = 8192

func boundedText(s string) string {
	s = s[:min(len(s), maxErrorBytes)]
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", "�"), "�")
	// Replacement characters may have expanded the original text.
	if len(s) > maxErrorBytes {
		s = strings.ToValidUTF8(s[:maxErrorBytes], "")
	}
	return s
}
