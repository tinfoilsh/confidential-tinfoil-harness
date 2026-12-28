package domain

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// SetTimerTool and CancelTimerTool let a model schedule or cancel a
// client-side wake-up timer on the current chat. Clients that run local timers
// (web and Chrome extension) opt in via TurnOptions.Timers.
const (
	SetTimerTool    = "set_timer"
	CancelTimerTool = "cancel_timer"

	MinTimerDelaySeconds = 30
	MaxTimerDelaySeconds = 86400
	MaxTimerReasonLength = 500

	TimerStatusScheduled = "scheduled"
	TimerStatusCancelled = "cancelled"

	setTimerDescription    = "Schedule a client-side wake-up timer for this chat. When the timer fires, this chat receives an automatic follow-up turn with the reason you gave so you can run a check, fetch fresh data, or act. Provide either delaySeconds (30 to 86400) for a relative delay or timeOfDay (HH:MM in 24-hour format in the user's timezone) for a specific clock time. Set repeat to true for recurring timers (every delaySeconds, or daily at timeOfDay). Setting a new timer replaces any existing timer on this chat."
	cancelTimerDescription = "Cancel the active client-side wake-up timer on this chat so no further automatic wake-ups fire."

	TimerInstructions = "You have set_timer and cancel_timer to schedule client-side wake-ups in this chat while the user's browser or extension stays open. Use delaySeconds (30 to 86400) for relative intervals or timeOfDay (HH:MM in the user's timezone) for a daily or scheduled clock time, and set repeat to true when the user wants periodic checks. Always provide a clear, self-contained reason describing what to check or do when the timer fires. When a scheduled timer message arrives, carry out the requested check or action right away using your tools. Recurring timers repeat automatically on the client, so do not call set_timer again on a recurring wake-up unless changing the schedule; call cancel_timer when the task is complete and no longer needs to repeat."
)

var timerTimeOfDayPattern = regexp.MustCompile(`^([01][0-9]|2[0-3]):([0-5][0-9])$`)

// ScheduledTimer describes an armed client-side wake-up timer returned by
// set_timer.
type ScheduledTimer struct {
	ID           string `json:"id"`
	FireAt       string `json:"fireAt"`
	DelaySeconds int    `json:"delaySeconds,omitempty"`
	TimeOfDay    string `json:"timeOfDay,omitempty"`
	Repeat       bool   `json:"repeat"`
	Reason       string `json:"reason"`
}

// TimerResult is the structured result emitted in TOOL_CALL_RESULT for
// set_timer and cancel_timer.
type TimerResult struct {
	Status string          `json:"status"`
	Timer  *ScheduledTimer `json:"timer,omitempty"`
}

type setTimerCall struct {
	DelaySeconds *float64 `json:"delaySeconds"`
	TimeOfDay    string   `json:"timeOfDay"`
	Repeat       bool     `json:"repeat"`
	Reason       string   `json:"reason"`
}

func (c setTimerCall) delayInt() (int, bool) {
	if c.DelaySeconds == nil {
		return 0, false
	}
	v := *c.DelaySeconds
	if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
		return 0, false
	}
	return int(v), true
}

func checkSetTimerCall(args string) error {
	var call setTimerCall
	if json.Unmarshal([]byte(cmp.Or(args, "{}")), &call) != nil {
		return errors.New("invalid timer arguments")
	}
	hasDelay := call.DelaySeconds != nil
	hasTime := call.TimeOfDay != ""
	if !hasDelay && !hasTime {
		return errors.New("provide either delaySeconds or timeOfDay")
	}
	if hasDelay && hasTime {
		return errors.New("provide either delaySeconds or timeOfDay, not both")
	}
	if hasDelay {
		delay, ok := call.delayInt()
		if !ok || delay < MinTimerDelaySeconds || delay > MaxTimerDelaySeconds {
			return fmt.Errorf("delaySeconds must be an integer between %d and %d", MinTimerDelaySeconds, MaxTimerDelaySeconds)
		}
	}
	if hasTime && !timerTimeOfDayPattern.MatchString(call.TimeOfDay) {
		return errors.New("timeOfDay must be HH:MM in 24-hour format")
	}
	reason := strings.TrimSpace(call.Reason)
	if reason == "" || utf8.RuneCountInString(reason) > MaxTimerReasonLength {
		return fmt.Errorf("reason must be 1 to %d characters", MaxTimerReasonLength)
	}
	return nil
}

// SetTimerWidget is the set_timer tool declaration.
var SetTimerWidget = sync.OnceValue(func() Widget {
	schema := api.Raw(api.Object{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []string{"reason"},
		"properties": api.Object{
			"delaySeconds": api.Object{
				"type":        "integer",
				"minimum":     MinTimerDelaySeconds,
				"maximum":     MaxTimerDelaySeconds,
				"description": "Relative delay in seconds before firing (30 to 86400). Provide either delaySeconds or timeOfDay, not both.",
			},
			"timeOfDay": api.Object{
				"type":        "string",
				"pattern":     `^([01][0-9]|2[0-3]):([0-5][0-9])$`,
				"description": "24-hour clock time HH:MM in the user's timezone (e.g. \"08:00\" or \"14:30\"). Fires at the next occurrence; pair with repeat: true for daily runs.",
			},
			"repeat": api.Object{
				"type":        "boolean",
				"description": "When true, repeats automatically every delaySeconds or daily at timeOfDay until cancelled.",
			},
			"reason": api.Object{
				"type":        "string",
				"minLength":   1,
				"maxLength":   MaxTimerReasonLength,
				"description": "Concise, self-contained instruction for what to check or do when the timer fires.",
			},
		},
	})
	resolved, err := resolveSchema(schema)
	if err != nil {
		panic("invalid set_timer schema: " + err.Error())
	}
	return Widget{Name: SetTimerTool, Description: setTimerDescription, Schema: schema, Resolved: resolved}
})

// CancelTimerWidget is the cancel_timer tool declaration.
var CancelTimerWidget = sync.OnceValue(func() Widget {
	schema := api.Raw(api.Object{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           api.Object{},
	})
	resolved, err := resolveSchema(schema)
	if err != nil {
		panic("invalid cancel_timer schema: " + err.Error())
	}
	return Widget{Name: CancelTimerTool, Description: cancelTimerDescription, Schema: schema, Resolved: resolved}
})

// ScheduleTimer computes the next fire time for a validated set_timer call and
// returns both the structured result for the client and the confirmation read
// by the model.
func ScheduleTimer(now time.Time, loc *time.Location, args string) (TimerResult, string) {
	if loc == nil {
		loc = time.UTC
	}
	var call setTimerCall
	_ = json.Unmarshal([]byte(cmp.Or(args, "{}")), &call)
	reason := strings.TrimSpace(call.Reason)

	delaySeconds, _ := call.delayInt()
	var fireAt time.Time
	if call.TimeOfDay != "" {
		fireAt = nextTimeOfDay(now.In(loc), call.TimeOfDay, loc)
	} else {
		fireAt = now.Add(time.Duration(delaySeconds) * time.Second)
	}

	timer := ScheduledTimer{
		ID:           "tmr_" + api.Token(),
		FireAt:       fireAt.UTC().Format(time.RFC3339),
		DelaySeconds: delaySeconds,
		TimeOfDay:    call.TimeOfDay,
		Repeat:       call.Repeat,
		Reason:       reason,
	}
	result := TimerResult{Status: TimerStatusScheduled, Timer: &timer}
	cadence := "one-time"
	if call.Repeat {
		if call.TimeOfDay != "" {
			cadence = "repeating daily at " + call.TimeOfDay
		} else {
			cadence = fmt.Sprintf("repeating every %ds", delaySeconds)
		}
	}
	read := fmt.Sprintf("[Timer scheduled (%s) for %s: %s. The client will wake this chat automatically while the browser stays open.]", cadence, fireAt.In(loc).Format(time.RFC1123), reason)
	return result, read
}

// CancelTimer returns the structured cancellation result and model confirmation.
func CancelTimer() (TimerResult, string) {
	return TimerResult{Status: TimerStatusCancelled}, "[Active timer cancelled.]"
}

func nextTimeOfDay(nowLocal time.Time, hhmm string, loc *time.Location) time.Time {
	parts := strings.Split(hhmm, ":")
	hour, _ := strconv.Atoi(parts[0])
	minute, _ := strconv.Atoi(parts[1])
	candidate := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), hour, minute, 0, 0, loc)
	if !candidate.After(nowLocal) {
		candidate = time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day()+1, hour, minute, 0, 0, loc)
	}
	return candidate
}
