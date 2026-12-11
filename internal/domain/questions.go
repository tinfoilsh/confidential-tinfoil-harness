package domain

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
)

// QuestionsWidget is the widget whose questions the user answers in place.
const QuestionsWidget = "render_questions"

// QuestionsShown is what the model reads once it has shown its questions.
const QuestionsShown = "The questions are shown to the user, who answers them in place. Their answers reach you with their next message."

// SingleSelection is how a question that takes one option says so.
const SingleSelection = "single"

// MaxWrittenAnswer bounds what the user writes in answer to one question, in
// Unicode code points.
const MaxWrittenAnswer = 2000

// questions are a questions widget's arguments.
type questions struct {
	Title     string     `json:"title"`
	Questions []question `json:"questions"`
}

type question struct {
	ID        string           `json:"id"`
	Prompt    string           `json:"prompt"`
	Selection string           `json:"selection"`
	Options   []QuestionOption `json:"options"`
	// FreeText is whether the user may write an answer of their own: in
	// place of an option of a single-choice question, or beside those picked
	// of any other.
	FreeText bool `json:"freeText"`
}

// QuestionOption is one answer a question offers.
type QuestionOption struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

// readQuestions reads a questions widget's arguments, refusing ids its
// schema cannot say are unique: a client keeps each answer by them.
func readQuestions(arguments string) (questions, error) {
	var q questions
	if err := json.Unmarshal([]byte(arguments), &q); err != nil {
		return questions{}, err
	}
	asked := map[string]bool{}
	for _, item := range q.Questions {
		if asked[item.ID] {
			return questions{}, fmt.Errorf("question id %q is used more than once", item.ID)
		}
		asked[item.ID] = true
		offered := map[string]bool{}
		for _, o := range item.Options {
			if offered[o.ID] {
				return questions{}, fmt.Errorf("option id %q is used more than once in question %q", o.ID, item.ID)
			}
			offered[o.ID] = true
		}
	}
	return q, nil
}

// answerableQuestions are the questions of a widget call the user can
// answer: one whose arguments the widget draws.
func answerableQuestions(b *Block) (questions, bool) {
	if b.Type != "tool_call" || b.Name != QuestionsWidget {
		return questions{}, false
	}
	for _, w := range WidgetCatalog() {
		if w.Name == QuestionsWidget && WidgetFailure(w, b.Arguments) == nil {
			q, err := readQuestions(b.Arguments)
			return q, err == nil
		}
	}
	return questions{}, false
}

// picked is the options of a question that ids name, in the order the
// question offers them, or why they cannot be its answer.
func (q *question) picked(ids []string) ([]string, error) {
	chosen := []string{}
	for _, o := range q.Options {
		if slices.Contains(ids, o.ID) {
			chosen = append(chosen, o.ID)
		}
	}
	for _, id := range ids {
		if !slices.Contains(chosen, id) {
			return nil, api.Err(409, "REVISION_CONFLICT", "The question no longer offers that option")
		}
	}
	if q.Selection == SingleSelection && len(chosen) != 1 {
		return nil, api.Err(400, "BAD_REQUEST", "A single-choice question takes one option")
	}
	return chosen, nil
}

// writes is what the user wrote in answer to the question, or why it cannot
// be its answer.
func (q *question) writes(text string) (string, error) {
	if !q.FreeText {
		return "", api.Err(409, "REVISION_CONFLICT", "The question no longer takes a written answer")
	}
	if strings.TrimSpace(text) == "" {
		return "", api.Err(400, "BAD_REQUEST", "A written answer says something")
	}
	if utf8.RuneCountInString(text) > MaxWrittenAnswer {
		return "", api.Err(400, "BAD_REQUEST", fmt.Sprintf("A written answer is at most %d characters", MaxWrittenAnswer))
	}
	return text, nil
}

// AnswerQuestions changes the answers the user gave in a questions widget of
// a reply: each question named in changes takes the options picked, or none
// to forget its picks, and each named in written takes what the user wrote,
// or none to forget that. A question with neither is unanswered. A
// single-choice question holds an option or a written answer, so giving it
// one removes the other. Questions not named keep their answers.
func AnswerQuestions(m *Message, callID string, changes map[string]*[]string, written map[string]*string) error {
	// Only a reply's widgets are read for the answers the next message sends.
	if m.Role != "assistant" {
		return api.Err(400, "BAD_REQUEST", "Only a reply takes answers")
	}
	index := slices.IndexFunc(m.Timeline, func(b Block) bool { return b.Type == "tool_call" && b.CallID() == callID })
	if index < 0 {
		return api.Err(409, "REVISION_CONFLICT", "The widget was removed")
	}
	block := &m.Timeline[index]
	if block.Name != QuestionsWidget {
		return api.Err(400, "BAD_REQUEST", "The widget takes no answers")
	}
	asked, ok := answerableQuestions(block)
	if !ok {
		return api.Err(400, "BAD_REQUEST", "The widget's questions cannot be answered")
	}
	answers, texts := maps.Clone(block.Answers), maps.Clone(block.Written)
	if answers == nil {
		answers = map[string][]string{}
	}
	if texts == nil {
		texts = map[string]string{}
	}
	questionOf := func(id string) (*question, error) {
		at := slices.IndexFunc(asked.Questions, func(q question) bool { return q.ID == id })
		if at < 0 {
			return nil, api.Err(409, "REVISION_CONFLICT", "The widget no longer asks that question")
		}
		return &asked.Questions[at], nil
	}
	for id, ids := range changes {
		q, err := questionOf(id)
		if err != nil {
			return err
		}
		if ids == nil {
			delete(answers, id)
			continue
		}
		chosen, err := q.picked(*ids)
		if err != nil {
			return err
		}
		if q.Selection == SingleSelection {
			if text := written[id]; text != nil {
				return api.Err(400, "BAD_REQUEST", "A single-choice question takes an option or a written answer")
			}
			delete(texts, id)
		}
		answers[id] = chosen
	}
	for id, text := range written {
		q, err := questionOf(id)
		if err != nil {
			return err
		}
		if text == nil {
			delete(texts, id)
			continue
		}
		wrote, err := q.writes(*text)
		if err != nil {
			return err
		}
		if q.Selection == SingleSelection {
			delete(answers, id)
		}
		texts[id] = wrote
	}
	block.Answers, block.Written = answers, texts
	if len(answers) == 0 {
		block.Answers = nil
	}
	if len(texts) == 0 {
		block.Written = nil
	}
	return nil
}

// WidgetAnswers is what the user had answered of one questions widget when
// they sent a message. It holds the questions' text, so the message reads
// the same however the widget changes later.
type WidgetAnswers struct {
	ToolCallID string             `json:"toolCallId"`
	Title      string             `json:"title,omitempty"`
	Questions  []AnsweredQuestion `json:"questions"`
}

// AnsweredQuestion is a question, the options picked for it and what the
// user wrote in answer to it. An answered question may have none picked, as
// a checklist with nothing ticked.
type AnsweredQuestion struct {
	ID       string           `json:"id"`
	Prompt   string           `json:"prompt"`
	Answered bool             `json:"answered"`
	Selected []QuestionOption `json:"selected"`
	Written  string           `json:"written,omitempty"`
}

// answersOf is what a questions widget's call holds answered now.
func answersOf(b *Block) (WidgetAnswers, bool) {
	asked, ok := answerableQuestions(b)
	if !ok {
		return WidgetAnswers{}, false
	}
	answers := WidgetAnswers{ToolCallID: b.CallID(), Title: asked.Title, Questions: []AnsweredQuestion{}}
	for _, q := range asked.Questions {
		ids, answered := b.Answers[q.ID]
		item := AnsweredQuestion{ID: q.ID, Prompt: q.Prompt, Answered: answered, Selected: []QuestionOption{}}
		for _, o := range q.Options {
			if slices.Contains(ids, o.ID) {
				item.Selected = append(item.Selected, o)
			}
		}
		if text := b.Written[q.ID]; text != "" {
			item.Answered, item.Written = true, text
		}
		answers.Questions = append(answers.Questions, item)
	}
	return answers, true
}

// answer is what one question was answered with: the options picked, by
// their ids, and what the user wrote.
type answer struct {
	picked  []string
	written string
}

func (a answer) equal(other answer) bool {
	return slices.Equal(a.picked, other.picked) && a.written == other.written
}

// given is what each answered question was answered with, by its id.
func (w *WidgetAnswers) given() map[string]answer {
	given := map[string]answer{}
	for _, q := range w.Questions {
		if !q.Answered {
			continue
		}
		a := answer{picked: []string{}, written: q.Written}
		for _, o := range q.Selected {
			a.picked = append(a.picked, o.ID)
		}
		given[q.ID] = a
	}
	return given
}

// PendingAnswers are the answers a new message after messages sends: those
// of each questions widget whose answers changed since a message last sent
// them, or that no message has sent yet.
func PendingAnswers(messages []Message) []WidgetAnswers {
	sent := map[string]map[string]answer{}
	for _, m := range messages {
		for _, answers := range m.Answers {
			sent[answers.ToolCallID] = answers.given()
		}
	}
	var pending []WidgetAnswers
	for i := range messages {
		if messages[i].Role != "assistant" {
			continue
		}
		for j := range messages[i].Timeline {
			current, ok := answersOf(&messages[i].Timeline[j])
			if !ok || maps.EqualFunc(current.given(), sent[current.ToolCallID], answer.equal) {
				continue
			}
			pending = append(pending, current)
		}
	}
	return pending
}

// KeepAnswers gives the questions widgets of a reply the answers another
// copy of it holds, as a continued reply takes those given while it ran.
func (m *Message) KeepAnswers(from *Message) {
	given := map[string]*Block{}
	for i, b := range from.Timeline {
		if b.Type == "tool_call" && b.Name == QuestionsWidget {
			given[b.CallID()] = &from.Timeline[i]
		}
	}
	if len(given) == 0 {
		return
	}
	m.Timeline = clonedSlice(m.Timeline)
	for i := range m.Timeline {
		b := &m.Timeline[i]
		if answered, ok := given[b.CallID()]; ok && b.Type == "tool_call" && b.Name == QuestionsWidget {
			b.Answers, b.Written = answered.Answers, answered.Written
		}
	}
}

// AnswersPrompt is how a message's answers read to the model.
func AnswersPrompt(answers []WidgetAnswers) string {
	var b strings.Builder
	b.WriteString("<question_answers>")
	for _, w := range answers {
		fmt.Fprintf(&b, "\nThe user's answers to the questions of %s call %s", QuestionsWidget, w.ToolCallID)
		if w.Title != "" {
			fmt.Fprintf(&b, " (%s)", w.Title)
		}
		b.WriteString(":")
		for i, q := range w.Questions {
			// An option is named by its id too, which tells apart options
			// that read the same.
			labels := []string{}
			for _, o := range q.Selected {
				labels = append(labels, fmt.Sprintf("[%s] %s", o.ID, o.Label))
			}
			answer := strings.Join(labels, "; ")
			switch {
			case !q.Answered:
				answer = "(not answered)"
			case len(labels) == 0:
				answer = "(none selected)"
			}
			fmt.Fprintf(&b, "\n%d. %s", i+1, q.Prompt)
			// What the user wrote stands alone where they picked nothing.
			if q.Written == "" || len(labels) > 0 {
				fmt.Fprintf(&b, "\nAnswer: %s", answer)
			}
			if q.Written != "" {
				fmt.Fprintf(&b, "\nWritten answer: %s", q.Written)
			}
		}
	}
	b.WriteString("\n</question_answers>")
	return b.String()
}
