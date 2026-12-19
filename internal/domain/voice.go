package domain

import (
	"cmp"
	"encoding/json"
	"errors"
	"sync"
)

// VoiceTool is the tool a spoken turn offers its model to change how its own
// voice sounds, where the conversation's client carries such a change out.
// The client reads the call from the reply's run, as it reads a widget's,
// and tells the voice harness, which speaks the replies after it so.
const VoiceTool = "set_voice"

// VoiceToolDone is what the model reads once its call was passed on.
const VoiceToolDone = "[your voice changes from your next reply on]"

const voiceToolDescription = "Changes how your own voice sounds in this spoken conversation, when the user asks for it: " +
	"its pace (slower, faster, or back to the usual one), or whether it is a male or a female voice. " +
	"The change is heard from your next reply on, so say in a few words that it will be."

const voiceToolSchema = `{
  "type":"object",
  "properties":{
    "pace":{"type":"string","enum":["slower","faster","usual"],"description":"A step slower or faster than now, or back to the usual pace."},
    "voice":{"type":"string","enum":["male","female"]}
  },
  "additionalProperties":false
}`

// checkVoiceCall holds a call of the voice tool to asking for something:
// its schema alone lets through one that names neither a pace nor a voice.
func checkVoiceCall(args string) error {
	var call struct{ Pace, Voice string }
	if json.Unmarshal([]byte(cmp.Or(args, "{}")), &call) != nil || call.Pace == "" && call.Voice == "" {
		return errors.New("give a pace, a voice, or both")
	}
	return nil
}

// VoiceWidget is the voice tool as a widget: a call its caller carries out,
// whose arguments are held to its schema before the caller is sent them.
var VoiceWidget = sync.OnceValue(func() Widget {
	resolved, err := resolveSchema(json.RawMessage(voiceToolSchema))
	if err != nil {
		panic("invalid voice tool schema")
	}
	return Widget{Name: VoiceTool, Description: voiceToolDescription, Schema: json.RawMessage(voiceToolSchema), Resolved: resolved}
})
