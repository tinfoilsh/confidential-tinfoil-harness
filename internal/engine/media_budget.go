package engine

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// MaxRequestMediaItems matches the inference sidecar's maxFeatureItems limit
// on images, audio clips, and videos in one chat completion request.
const MaxRequestMediaItems = 64

type attachmentRef struct {
	msg, att int
}

type pageRef struct {
	msg, att, page int
}

// mediaSelection records which image attachments and PDF page renders fit
// within MaxRequestMediaItems when a conversation carries more than that.
type mediaSelection struct {
	attachments map[attachmentRef]bool
	pages       map[pageRef]bool
}

func (m *mediaSelection) allowsAttachment(msg, att int) bool {
	return m == nil || m.attachments[attachmentRef{msg, att}]
}

func (m *mediaSelection) allowsPage(msg, att, page int) bool {
	return m == nil || m.pages[pageRef{msg, att, page}]
}

func errTooManyMedia() *api.Error {
	return api.Err(413, "CONTEXT_TOO_LARGE", fmt.Sprintf("This message carries more than %d images. Send fewer images at once.", MaxRequestMediaItems)).WithAction(api.ActionRevise)
}

func bunkerHasOriginal(a *domain.Attachment) bool {
	return a.BunkerName != "" && a.Original != nil && (a.Size == nil || *a.Size <= maxCopiedFile)
}

// selectRequestMedia allocates up to limit image items across messages after
// the latest compaction marker. Explicit image uploads take priority over
// scanned/image-only PDF pages, which take priority over redundant text-backed
// PDF page renders; within each tier newer messages win. Returns (nil, false)
// when all media already fits.
func selectRequestMedia(messages []domain.Message, latest int, vision bool, limit int) (*mediaSelection, bool) {
	if !vision || limit <= 0 {
		return nil, false
	}
	latestUser := -1
	for i := len(messages) - 1; i > latest; i-- {
		if messages[i].Role == "user" {
			latestUser = i
			break
		}
	}
	type attItem struct {
		ref   attachmentRef
		tiles int
	}
	var explicit []attItem
	var scannedPages []pageRef
	var textPages []pageRef
	total := 0
	latestExplicit := 0

	for i := latest + 1; i < len(messages); i++ {
		m := &messages[i]
		if m.Role != "user" {
			continue
		}
		for j := range m.Attachments {
			a := &m.Attachments[j]
			if a.IsImage() {
				if len(a.Tiles) == 0 {
					continue
				}
				explicit = append(explicit, attItem{ref: attachmentRef{i, j}, tiles: len(a.Tiles)})
				total += len(a.Tiles)
				if i == latestUser {
					latestExplicit += len(a.Tiles)
				}
				continue
			}
			if a.NoteOnly || bunkerHasOriginal(a) || len(a.Pages) == 0 {
				continue
			}
			for k, page := range a.Pages {
				if page.Image == "" {
					continue
				}
				total++
				if page.IsScanned || strings.TrimSpace(page.Text) == "" {
					scannedPages = append(scannedPages, pageRef{i, j, k})
				} else {
					textPages = append(textPages, pageRef{i, j, k})
				}
			}
		}
	}
	if latestExplicit > limit {
		return nil, true
	}
	if total <= limit {
		return nil, false
	}

	sel := &mediaSelection{
		attachments: map[attachmentRef]bool{},
		pages:       map[pageRef]bool{},
	}
	remaining := limit

	// Keep newest messages first within each tier, preserving attachment/page
	// order inside the same message.
	sortMsgDesc := func(aMsg, bMsg, aSub, bSub int) int {
		if aMsg != bMsg {
			if aMsg > bMsg {
				return -1
			}
			return 1
		}
		if aSub < bSub {
			return -1
		}
		if aSub > bSub {
			return 1
		}
		return 0
	}

	slices.SortStableFunc(explicit, func(a, b attItem) int {
		return sortMsgDesc(a.ref.msg, b.ref.msg, a.ref.att, b.ref.att)
	})
	for _, item := range explicit {
		if item.tiles <= remaining {
			sel.attachments[item.ref] = true
			remaining -= item.tiles
		}
	}

	for _, tier := range [][]pageRef{scannedPages, textPages} {
		slices.SortStableFunc(tier, func(a, b pageRef) int {
			if d := sortMsgDesc(a.msg, b.msg, a.att, b.att); d != 0 {
				return d
			}
			if a.page < b.page {
				return -1
			}
			if a.page > b.page {
				return 1
			}
			return 0
		})
		for _, ref := range tier {
			if remaining <= 0 {
				break
			}
			sel.pages[ref] = true
			remaining--
		}
	}

	return sel, false
}

// countConversationMedia counts image_url content parts across conversation.
func countConversationMedia(conversation []json.RawMessage) int {
	total := 0
	for _, raw := range conversation {
		msg := api.Obj(api.Parsed(raw))
		for _, p := range api.Arr(msg["content"]) {
			if api.Str(api.Obj(p)["type"]) == "image_url" {
				total++
			}
		}
	}
	return total
}

// enforceMediaCap trims excess image_url parts from conversation so no model
// call exceeds limit, dropping older tool-turn images in conversation[history:]
// first and then oldest history images in conversation[:history].
func enforceMediaCap(conversation []json.RawMessage, history, limit int) []json.RawMessage {
	excess := countConversationMedia(conversation) - limit
	if excess <= 0 {
		return conversation
	}
	out := slices.Clone(conversation)
	strip := func(start, end int) {
		for i := start; i < end && excess > 0; i++ {
			msg := api.Obj(api.Parsed(out[i]))
			parts := api.Arr(msg["content"])
			if len(parts) == 0 {
				continue
			}
			changed := false
			kept := make([]any, 0, len(parts))
			for _, p := range parts {
				if excess > 0 && api.Str(api.Obj(p)["type"]) == "image_url" {
					excess--
					changed = true
					continue
				}
				kept = append(kept, p)
			}
			if !changed {
				continue
			}
			if len(kept) == 0 {
				kept = []any{api.Object{"type": "text", "text": "[Image omitted to fit the request image limit]"}}
			}
			msg["content"] = kept
			out[i] = api.Raw(msg)
		}
	}
	// Drop older in-flight tool images before earlier conversation history,
	// preserving images produced by the latest tool round.
	lastAssistant := history
	for i := len(out) - 1; i >= history; i-- {
		if role(out[i]) == "assistant" {
			lastAssistant = i
			break
		}
	}
	if lastAssistant > history {
		strip(history, lastAssistant)
	}
	if excess > 0 && history > 0 {
		strip(0, min(history, len(out)))
	}
	if excess > 0 && lastAssistant < len(out) {
		strip(lastAssistant, len(out))
	}
	return out
}
