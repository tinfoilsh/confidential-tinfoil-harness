package engine

import (
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// applyTurn makes the change a turn's kind makes to a transcript before its
// reply: a new or edited question, or the cut a regeneration or
// continuation starts from. An answer to the last question, or a compaction,
// changes nothing.
func applyTurn(t *domain.Thread, in *TurnRequest, messageID string, attachments []domain.Attachment) error {
	if t.MessageIndex(messageID) >= 0 {
		return nil
	}
	messages := t.Messages
	content, quote := domain.ValueOr(in.Content, ""), domain.ValueOr(in.Quote, "")
	var research *domain.Research
	if in.Kind == "edit" || in.Kind == "regenerate" || in.Kind == "continue" {
		index := t.MessageIndex(in.MessageID)
		// A continuation names its reply or extends the last message.
		if in.Kind == "continue" && in.MessageID == "" {
			index = len(messages) - 1
		}
		if index < 0 {
			return api.Err(404, "THREAD_NOT_FOUND", "The message was not found")
		}
		role := "user"
		if in.Kind != "edit" {
			role = "assistant"
		}
		if messages[index].Role != role {
			return api.Err(400, "BAD_REQUEST", "The turn kind does not match the message role")
		}
		if in.Kind == "edit" {
			if in.Content == nil {
				content = messages[index].Content
			}
			if in.Attachments == nil {
				attachments = messages[index].Attachments
				if attachments == nil {
					attachments = []domain.Attachment{}
				}
			}
			if in.Quote == nil {
				quote = messages[index].Quote
			}
			// An edited question still asks for deep research if it did.
			research = messages[index].Research
		}
		// As on the web client, the continued reply becomes the last message.
		if in.Kind == "continue" {
			index++
		}
		messages = messages[:index]
	}
	if in.Kind == "ask" {
		content, quote = domain.ValueOr(in.Quote, ""), ""
	}
	if in.Kind != "regenerate" && in.Kind != "retryToolCall" && in.Kind != "continue" && in.Kind != "answer" && in.Kind != "compact" {
		message := domain.Message{ID: messageID, Role: "user", Content: content, Quote: quote, Attachments: attachments, CreatedAt: api.Timestamp(), Research: research, Spoken: in.speakers}
		// A question sends the answers the user gave since the last one, so
		// later changes leave what earlier replies read as it was.
		if in.Kind == "send" || in.Kind == "edit" {
			message.Answers = domain.PendingAnswers(messages)
		}
		if in.Kind == "send" && strings.TrimSpace(content) == "" && strings.TrimSpace(quote) == "" && len(attachments) == 0 && len(message.Answers) == 0 {
			return api.Err(400, "BAD_REQUEST", "A message, attachment or answer is required")
		}
		messages = append(messages, message)
	}
	t.Messages = messages
	return nil
}

// retried is the turn a retry carries out, which the chat decides: a failed
// compaction compacts again, a failed or stopped continuation continues
// again, any other last reply is regenerated, and a last question without a
// reply is answered. A marker that ends the chat is read past, so the reply
// it covers is regenerated or continued without it.
func retried(t *domain.Thread, in *TurnRequest) (*TurnRequest, error) {
	messages := t.Messages
	if n := len(messages); n > 1 && messages[n-1].Role == domain.CompactionRole {
		messages = messages[:n-1]
	}
	if len(messages) == 0 {
		return nil, api.Err(400, "BAD_REQUEST", "The chat has nothing to retry")
	}
	turn, last := *in, messages[len(messages)-1]
	switch {
	case t.LastRequestKind == "compact":
		turn.Kind, turn.MessageID = "compact", ""
	case last.Role == "user":
		turn.Kind, turn.MessageID = "answer", ""
	case t.LastRequestKind == missingReport && !in.Local && last.Role == "assistant" && domain.ValueOr(last.IsError, false) && last.Research == nil && researches(t, "answer"):
		turn.Kind, turn.MessageID, turn.reportOnly = "continue", last.ID, true
		turn.Widgets, turn.Options.WebSearch, turn.Options.Timers = nil, new(false), false
	case t.LastRequestKind == "continue" && (domain.ValueOr(last.IsError, false) || domain.ValueOr(last.IsInterrupted, false)):
		turn.Kind, turn.MessageID = "continue", last.ID
	default:
		turn.Kind, turn.MessageID = "regenerate", last.ID
	}
	return &turn, nil
}
