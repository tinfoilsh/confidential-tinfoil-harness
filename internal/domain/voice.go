package domain

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// VoiceTool is the tool a spoken turn offers its model to change how its own
// voice sounds, once the voice harness has told what voice the reply is read
// with. The harness works out the voice a call asks for and tells the voice
// harness, which reads what follows of the reply with it, and the replies
// after it. No client has a part in it.
const VoiceTool = "set_voice"

const (
	paceSlower = "slower"
	paceFaster = "faster"
	paceUsual  = "usual"
	// voicePaceStep is what one call that asks for a slower or a faster pace
	// divides or multiplies the pace by.
	voicePaceStep = 1.15

	genderMale   = "male"
	genderFemale = "female"

	voiceToolDescription = "Changes how your own voice sounds in this spoken conversation, when the user asks for it: " +
		"its pace, or the voice itself. Call this tool before replying to each request, even when the user asks again. " +
		"The change is heard from your next sentence on. Confirm the result briefly and only report a limit when the result says you reached it."
	voicePaceDescription = "One step slower or faster than the current speed, or back to the usual pace. Several steps may be available in either direction."
	voicePaceFormat      = "%s (%gx; range %gx to %gx)"
)

// Voice is the voice a spoken reply is read with, as the voice harness names
// it: a speech model, one of its voices, and the pace.
type Voice struct {
	Model string  `json:"model"`
	Voice string  `json:"voice"`
	Speed float64 `json:"speed"`
}

// voiceCall is the arguments of a call of the voice tool.
type voiceCall struct {
	Pace  string `json:"pace"`
	Voice string `json:"voice"`
}

// checkVoiceCall holds a call of the voice tool to asking for something:
// its schema alone lets through one that names neither a pace nor a voice.
func checkVoiceCall(args string) error {
	var call voiceCall
	if json.Unmarshal([]byte(cmp.Or(args, "{}")), &call) != nil || call.Pace == "" && call.Voice == "" {
		return errors.New("give a pace, a voice, or both")
	}
	return nil
}

// VoiceWidget is the voice tool as the model is offered it, with the voices
// of the compiled catalog. Its arguments are held to its schema as a
// widget's are, and its calls are carried out by the harness.
var VoiceWidget = sync.OnceValue(func() Widget {
	catalog := BuiltInVoices()
	voices, known := []string{genderMale, genderFemale}, make([]string, len(catalog.Voices))
	for index, voice := range catalog.Voices {
		voices, known[index] = append(voices, voice.ID), voice.ID+" is "+voice.described()
	}
	schema := api.Raw(api.Object{"type": "object", "additionalProperties": false, "properties": api.Object{
		"pace": api.Object{"type": "string", "enum": []string{paceSlower, paceFaster, paceUsual}, "description": voicePaceDescription},
		"voice": api.Object{"type": "string", "enum": voices, "description": genderMale + " or " + genderFemale +
			" for a voice of that gender in the current language, or one voice by ID: " + strings.Join(known, "; ") + "."},
	}})
	resolved, err := resolveSchema(schema)
	if err != nil {
		panic("invalid voice tool schema")
	}
	return Widget{Name: VoiceTool, Description: voiceToolDescription, Schema: schema, Resolved: resolved}
})

// described is a voice as the model is told of it: its name, then what it
// sounds like.
func (p VoicePreset) described() string {
	traits := []string{p.Language}
	if p.Style != "" {
		traits = append(traits, strings.ToLower(p.Style))
	}
	if p.Gender != "" {
		traits = append(traits, p.Gender)
	}
	return p.Name + " (" + strings.Join(traits, ", ") + ")"
}

// preset is the catalog's voice a reply is read with, if it is one of them.
func (c *VoiceCatalog) preset(v Voice) (VoicePreset, bool) {
	at := slices.IndexFunc(c.Voices, func(p VoicePreset) bool { return v.Model == c.Model && p.ID == v.Voice })
	if at < 0 {
		return VoicePreset{}, false
	}
	return c.Voices[at], true
}

// Describe says how a voice sounds, as the model is told of its own: the
// voice, when the catalog knows it, and how its pace compares with the usual
// one.
func (c *VoiceCatalog) Describe(v Voice) string {
	pace := "at the usual pace"
	switch {
	case v.Speed <= c.MinSpeed:
		pace = "at the slowest pace there is"
	case v.Speed >= c.MaxSpeed:
		pace = "at the fastest pace there is"
	case v.Speed < c.DefaultSpeed:
		pace = "slower than usual"
	case v.Speed > c.DefaultSpeed:
		pace = "faster than usual"
	}
	pace = fmt.Sprintf(voicePaceFormat, pace, v.Speed, c.MinSpeed, c.MaxSpeed)
	if preset, known := c.preset(v); known {
		return "as " + preset.described() + ", " + pace
	}
	return pace
}

// Revoice returns the voice a call of the voice tool asks for in place of
// the one a reply is read with, and what the call's model reads of it. A
// slower or faster pace is one step from the pace as it is, within the
// catalog's bounds. A gender is the catalog's voice of that gender nearest
// to the one in place: of its language and style, else of its language, else
// the first there is.
func (c *VoiceCatalog) Revoice(now Voice, args string) (Voice, string) {
	var call voiceCall
	json.Unmarshal([]byte(cmp.Or(args, "{}")), &call)
	next := now
	switch call.Pace {
	case paceSlower:
		next.Speed = now.Speed / voicePaceStep
	case paceFaster:
		next.Speed = now.Speed * voicePaceStep
	case paceUsual:
		next.Speed = c.DefaultSpeed
	}
	if call.Pace != "" {
		// A pace the tool sets is a whole number of the catalog's steps.
		perUnit := math.Round(1 / c.SpeedStep)
		next.Speed = math.Round(min(max(next.Speed, c.MinSpeed), c.MaxSpeed)*perUnit) / perUnit
	}
	switch current, known := c.preset(now); {
	case call.Voice == genderMale || call.Voice == genderFemale:
		if known && current.Gender == call.Voice {
			break
		}
		nearest, likeness := -1, -1
		for index, preset := range c.Voices {
			if preset.Gender != call.Voice || (known && preset.Language != current.Language) {
				continue
			}
			like := 0
			if known && preset.Style == current.Style {
				like = 1
			}
			if like > likeness {
				nearest, likeness = index, like
			}
		}
		if nearest < 0 {
			return next, fmt.Sprintf("[No %s voice is available in this language. You speak %s. Ask before switching languages.]", call.Voice, c.Describe(next))
		}
		next.Model, next.Voice = c.Model, c.Voices[nearest].ID
	case call.Voice != "":
		next.Model, next.Voice = c.Model, call.Voice
	}
	if next == now {
		return now, fmt.Sprintf("[Nothing changed: you already speak %s.]", c.Describe(now))
	}
	return next, fmt.Sprintf("[Done: from your next sentence on you speak %s, for the rest of this conversation.]", c.Describe(next))
}
