package domain

import (
	"strconv"
	"strings"
)

// SpokenPart is words of a spoken question that one speaker said. Speaker is
// the speaker's number, from 1 in the order the voice session first heard
// the voices, and Name the name of a speaker the session's client named
// instead. A part of a speaker nobody could tell has neither. Overheard is
// set for words the voice session took as not said to the assistant.
type SpokenPart struct {
	Speaker   int    `json:"speaker,omitempty"`
	Name      string `json:"name,omitempty"`
	Text      string `json:"text"`
	Overheard bool   `json:"overheard,omitempty"`
}

const (
	// speakerSeparator is between the words of two speakers in a spoken
	// question's content, and partSeparator between parts that one speaker
	// said in a row.
	speakerSeparator = "\n\n"
	partSeparator    = " "
	// numberedSpeaker starts the label of a speaker known by number, and
	// labelSeparator follows a label on a line the model reads.
	numberedSpeaker = "Speaker "
	labelSeparator  = ": "
)

// label is who said a part as the model reads it, and empty for a speaker
// nobody could tell.
func (p SpokenPart) label() string {
	switch {
	case p.Name != "":
		return p.Name
	case p.Speaker > 0:
		return numberedSpeaker + strconv.Itoa(p.Speaker)
	}
	return ""
}

// HeardParts is a spoken question's parts as a chat keeps them: those that
// hold words, with the parts one speaker said in a row as one, unless only
// some of them were overheard.
func HeardParts(parts []SpokenPart) []SpokenPart {
	var heard []SpokenPart
	for _, part := range parts {
		part.Speaker, part.Name, part.Text = max(part.Speaker, 0), strings.TrimSpace(part.Name), strings.TrimSpace(part.Text)
		if part.Text == "" {
			continue
		}
		if last := len(heard) - 1; last >= 0 && heard[last].Speaker == part.Speaker && heard[last].Name == part.Name && heard[last].Overheard == part.Overheard {
			heard[last].Text += partSeparator + part.Text
			continue
		}
		heard = append(heard, part)
	}
	return heard
}

// SpokenWords is the content of a spoken question that has parts: their
// words alone, those of each speaker apart, so that a client that draws no
// speakers shows what was said and nothing else.
func SpokenWords(parts []SpokenPart) string {
	words := make([]string, len(parts))
	for index, part := range parts {
		words[index] = part.Text
	}
	return strings.Join(words, speakerSeparator)
}

// SpokenLines is a spoken question as the model reads it in a chat that
// several people spoke in: a line for each part, which starts with who said
// it when that is known.
func SpokenLines(parts []SpokenPart) string {
	lines := make([]string, len(parts))
	for index, part := range parts {
		lines[index] = part.Text
		if label := part.label(); label != "" {
			lines[index] = label + labelSeparator + part.Text
		}
	}
	return strings.Join(lines, "\n")
}

// SeveralSpeakers reports whether messages hold the words of more than one
// speaker a voice session told apart.
func SeveralSpeakers(messages []Message) bool {
	first := ""
	for index := range messages {
		for _, part := range messages[index].Spoken {
			switch label := part.label(); {
			case label == "":
			case first == "":
				first = label
			case label != first:
				return true
			}
		}
	}
	return false
}
