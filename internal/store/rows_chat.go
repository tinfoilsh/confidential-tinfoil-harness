package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
)

// maxAttachmentRefsPerChat is the most attachments the control plane
// accepts a chat naming in one push.
const maxAttachmentRefsPerChat = 500

// chatAttachmentRefs is the distinct ids of the stored attachments a chat
// names: every attachment carrying a server key, and every uploaded file
// an attachment keeps. One without a key was never uploaded, so has no
// index row to keep alive. Only the fields liveness needs are read, so a
// chat field of an unexpected type cannot hide a live attachment. A
// plaintext without that shape returns nil: its references are unknown,
// and the control plane keeps every blob under the chat.
func chatAttachmentRefs(plaintext []byte) []string {
	var chat struct {
		Messages []struct {
			Attachments []map[string]json.RawMessage `json:"attachments"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(plaintext, &chat); err != nil {
		return nil
	}
	refs := []string{}
	seen := make(map[string]struct{})
	add := func(id string) {
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		refs = append(refs, id)
	}
	for _, message := range chat.Messages {
		for _, attachment := range message.Attachments {
			var id string
			if json.Unmarshal(attachment["id"], &id) == nil && id != "" && attachmentServerKey(attachment) != "" {
				add(id)
			}
			var original struct {
				ID            string `json:"id"`
				EncryptionKey string `json:"encryptionKey"`
			}
			if json.Unmarshal(attachment["original"], &original) == nil && original.ID != "" && original.EncryptionKey != "" {
				add(original.ID)
			}
		}
	}
	return refs
}

// attachmentServerKey is the per-attachment key stored on an attachment,
// under the field older clients used as well as the current one.
func attachmentServerKey(raw map[string]json.RawMessage) string {
	for _, field := range []string{"encryptionKey", "key"} {
		var value string
		if json.Unmarshal(raw[field], &value) == nil && value != "" {
			return value
		}
	}
	return ""
}

// chatTimes are a chat's creation time and its last conversation activity:
// the later of its creation time and its newest message timestamp. Clients
// order the chat list by the same rules, so they must stay in step with the
// web app and iOS. Timestamps that are missing or not RFC 3339 strings are
// ignored, and a time is zero when none remain.
func chatTimes(plaintext []byte) (createdAt, activityAt time.Time) {
	var chat struct {
		CreatedAt json.RawMessage   `json:"createdAt"`
		Messages  []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(plaintext, &chat); err != nil {
		return time.Time{}, time.Time{}
	}
	consider := func(raw json.RawMessage) bool {
		var value string
		if json.Unmarshal(raw, &value) != nil {
			return false
		}
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return false
		}
		if parsed.After(activityAt) {
			activityAt = parsed
		}
		return true
	}
	if consider(chat.CreatedAt) {
		createdAt = activityAt
	}
	for _, rawMessage := range chat.Messages {
		var message struct {
			Timestamp json.RawMessage `json:"timestamp"`
			CreatedAt json.RawMessage `json:"createdAt"`
		}
		if json.Unmarshal(rawMessage, &message) == nil {
			if !consider(message.CreatedAt) {
				consider(message.Timestamp)
			}
		}
	}
	return createdAt, activityAt
}

// backfillChatTimes records the activity time and the creation time of a
// chat whose row was written before the control plane tracked them, from
// the plaintext just opened. etag is the row's current etag, which differs
// from the one read when the pull resealed the row. It is best effort: the
// control plane applies each only while the row is still at etag and has
// no value, and a failure leaves the row sorting by its write time until
// the next pull.
func (r *Rows) backfillChatTimes(ctx context.Context, p *auth.Principal, scope, id string, blob *controlplane.GetBlobResponse, etag string, plaintext []byte) {
	if scope != "chat" || blob.ActivityAt != nil && blob.ChatCreatedAt != nil {
		return
	}
	createdAt, activityAt := chatTimes(plaintext)
	if blob.ActivityAt == nil && !activityAt.IsZero() {
		_ = r.Controlplane.BackfillChatActivity(ctx, CallerOf(p), id, etag, activityAt)
	}
	if blob.ChatCreatedAt == nil && !createdAt.IsZero() {
		_ = r.Controlplane.BackfillChatCreatedAt(ctx, CallerOf(p), id, etag, createdAt)
	}
}
