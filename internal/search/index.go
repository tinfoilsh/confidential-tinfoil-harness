package search

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/buckets"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/controlplane"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/searchindex"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/store"
)

// The index object: the encoded index, gzipped before the bucket seals it
// (sealed bytes do not compress), under a key that names the fence it
// was published under and a random suffix, so a publication never
// overwrites the object another replica reads.

const (
	objectKeyPrefix = "search-index-v1"
	// objectKeySuffixBytes is the random part of an object key.
	objectKeySuffixBytes = 16

	// maxDecodedBytes caps the inflated index, so a corrupted or hostile
	// object cannot balloon memory: searchindex.MaxChats entries at their
	// worst footprint, with ample margin.
	maxDecodedBytes = 512 << 20
	// maxStoredBytes caps the object read from the bucket before it is
	// inflated: the decoded cap plus gzip framing.
	maxStoredBytes = maxDecodedBytes + (1 << 20)

	// A publication that lost to another replica's is tried again, from
	// that replica's object, up to publishAttempts times.
	publishAttempts = 3
	// An object left behind by a publication is deleted within
	// orphanCleanupTimeout; a publication whose answer was lost is
	// reconciled against the control plane within reconcileTimeout.
	orphanCleanupTimeout = 5 * time.Second
	reconcileTimeout     = 5 * time.Second
)

var (
	errIndexUnreadable = api.Err(502, "UPSTREAM_REFUSED", "The search index could not be read")
	errIndexNotStored  = api.Err(502, "UPSTREAM_REFUSED", "The search index could not be stored")
	errIndexContended  = api.Err(503, "SEARCH_INDEX_FAILED", "The search index changed during every publication attempt")
)

// loadState is how an index was obtained. Missing and unreadable both
// give a fresh empty index, but say different things about coverage: a
// missing object may be a caller who never had one, while an unreadable
// one existed and its contents are lost (another key, corruption, a
// model change), so anything built on it is known to be incomplete.
type loadState int

const (
	loadOK loadState = iota
	loadMissing
	loadUnreadable
)

// maxStoredIndexBytes is what load reads at most; a test lowers it.
var maxStoredIndexBytes int64 = maxStoredBytes

// Callers hold the owner's lock from the publication lookup through the
// last use of the index. Another replica can still retire the object in
// between. Follow a replacement, but preserve errors on the current object.
func (s *Service) loadPublished(ctx context.Context, c caller) (*controlplane.SearchIndexState, *searchindex.Index, loadState, error) {
	publication, objectKey, err := s.publication(ctx, c)
	if err != nil {
		return nil, nil, loadUnreadable, err
	}
	for attempt := 1; ; attempt++ {
		ix, state, err := s.load(ctx, c.owner(), objectKey, c.indexKey)
		if objectKey == "" && publication.ObjectKey != "" {
			state = loadUnreadable
		}
		if objectKey == "" || state == loadOK || attempt == publishAttempts || ctx.Err() != nil {
			return publication, ix, state, err
		}
		next, nextKey, lookupErr := s.publication(ctx, c)
		if lookupErr != nil {
			return nil, nil, loadUnreadable, lookupErr
		}
		if next.ObjectKey == publication.ObjectKey {
			return publication, ix, state, err
		}
		publication, objectKey = next, nextKey
	}
}

// load is the caller's decoded index, from the cache when it has it and
// from the bucket otherwise. A missing object, an index sealed under
// another key, an unknown format or a model change give a fresh empty
// index with a degraded state, which is never cached, so callers can
// report a rebuild rather than fail. Callers hold the owner's lock,
// shared or exclusive, since a cached index is shared across requests.
func (s *Service) load(ctx context.Context, owner, objectKey string, indexKey []byte) (*searchindex.Index, loadState, error) {
	model := s.Embedder.Model()
	if objectKey == "" {
		return searchindex.New(model), loadMissing, nil
	}
	key := cacheKey(indexKey, objectKey)
	if ix, ok := s.cache.get(owner, key); ok {
		if ix.Compatible(model) {
			return ix, loadOK, nil
		}
		s.cache.drop(owner)
	}
	// Loads of one object at once read it once, which goes on for the
	// others should the caller that began it leave.
	read, err, _ := s.reads.Do(owner+"\x00"+string(key[:]), func() (any, error) {
		return s.read(context.WithoutCancel(ctx), owner, objectKey, indexKey, key)
	})
	if err != nil {
		return nil, loadUnreadable, err
	}
	loaded := read.(readIndex)
	if loaded.ix == nil {
		return searchindex.New(model), loaded.state, nil
	}
	return loaded.ix, loadOK, nil
}

// readIndex is an index object as read: decoded, or nil and why not.
type readIndex struct {
	ix    *searchindex.Index
	state loadState
}

// read reads and decodes an index object, and caches one it decoded.
func (s *Service) read(ctx context.Context, owner, objectKey string, indexKey []byte, key [sha256.Size]byte) (readIndex, error) {
	raw, err := s.Buckets.GetLimited(ctx, owner, objectKey, indexKey, maxStoredIndexBytes)
	switch {
	case errors.Is(err, buckets.ErrNotFound):
		return readIndex{state: loadMissing}, nil
	case errors.Is(err, buckets.ErrForbidden), errors.Is(err, buckets.ErrTooLarge):
		return readIndex{state: loadUnreadable}, nil
	case err != nil:
		return readIndex{}, errIndexUnreadable
	}
	encoded, err := gunzipIndex(raw)
	if err != nil {
		return readIndex{state: loadUnreadable}, nil
	}
	ix, err := searchindex.Decode(encoded)
	if err != nil {
		return readIndex{state: loadUnreadable}, nil
	}
	ix.UseModel(s.Embedder.Model())
	s.cache.put(owner, key, ix, len(encoded))
	return readIndex{ix: ix, state: loadOK}, nil
}

func gunzipIndex(compressed []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, maxDecodedBytes+1))
	if err != nil {
		return nil, err
	}
	if len(out) > maxDecodedBytes {
		return nil, errors.New("search: the index exceeds the decoded size limit")
	}
	return out, nil
}

// save writes the index, gzipped, to the bucket under objectKey. A saved
// index is cached; a failed save drops the cache, so the next operation
// reloads the last stored state rather than serve a change that was
// never stored.
func (s *Service) save(ctx context.Context, owner, objectKey string, indexKey []byte, ix *searchindex.Index) error {
	encoded, err := ix.Encode()
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(encoded); err != nil {
		_ = zw.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	if err := s.Buckets.Put(ctx, owner, objectKey, buf.Bytes(), indexKey); err != nil {
		s.cache.drop(owner)
		return errIndexNotStored
	}
	s.cache.put(owner, cacheKey(indexKey, objectKey), ix, len(encoded))
	return nil
}

// deleteObject drops an index object no publication names, best effort
// and detached from the request: one left behind is also swept later.
func (s *Service) deleteObject(ctx context.Context, owner, objectKey string) {
	if objectKey == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), orphanCleanupTimeout)
	defer cancel()
	_ = s.Buckets.Delete(ctx, owner, objectKey)
}

func newObjectKey(fence int64) (string, error) {
	var suffix [objectKeySuffixBytes]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%d-%s", objectKeyPrefix, fence, hex.EncodeToString(suffix[:])), nil
}

// publish stores the index as a new object and names it in the control
// plane's publication record at the generation state was read at, as
// covering the source through covered. The object the record named
// before is dropped. A publication another replica's got ahead of is a
// *controlplane.SearchIndexConflictError, with this one's object dropped;
// one whose answer was lost is read back, so a publication that landed
// is not taken for a failure.
func (s *Service) publish(ctx context.Context, c caller, state *controlplane.SearchIndexState, covered int64, incomplete bool, ix *searchindex.Index) (*controlplane.SearchIndexState, error) {
	owner := c.owner()
	objectKey, err := newObjectKey(state.FenceGeneration)
	if err != nil {
		return nil, err
	}
	if err := s.save(ctx, owner, objectKey, c.indexKey, ix); err != nil {
		return nil, err
	}
	published, err := s.Controlplane.PublishSearchIndex(ctx, controlplane.PublishSearchIndexRequest{
		Caller:                store.CallerOf(c.p),
		ExpectedGeneration:    state.PublicationGeneration,
		ExpectedFence:         state.FenceGeneration,
		CoveredSourceRevision: covered,
		ObjectKey:             objectKey,
		KeyID:                 c.kid,
		Model:                 s.Embedder.Model(),
		Incomplete:            incomplete,
	})
	if err != nil {
		s.cache.drop(owner)
		var conflict *controlplane.SearchIndexConflictError
		if errors.As(err, &conflict) {
			s.deleteObject(ctx, owner, objectKey)
			return nil, err
		}
		reconcileCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reconcileTimeout)
		defer cancel()
		if current, reconcileErr := s.Controlplane.GetSearchIndexState(reconcileCtx, store.CallerOf(c.p)); reconcileErr == nil {
			if current.ObjectKey == objectKey {
				s.deleteObject(ctx, owner, state.ObjectKey)
				return current, nil
			}
			s.deleteObject(ctx, owner, objectKey)
		}
		return nil, store.FromControlplane(err)
	}
	if !incomplete {
		s.cache.publishedComplete(owner, cacheKey(c.indexKey, objectKey), published.PublicationGeneration)
	}
	s.deleteObject(ctx, owner, state.ObjectKey)
	return published, nil
}

// completeThrough is whether the published index covers every write up to
// the revision it was published at: the control plane says so, or this
// process published it as complete and only a write that landed meanwhile
// made the control plane say otherwise.
func (s *Service) completeThrough(c caller, publication *controlplane.SearchIndexState) bool {
	return !publication.PublicationIncomplete || s.cache.completeAt(c.owner(), cacheKey(c.indexKey, publication.ObjectKey), publication.PublicationGeneration)
}

// isConflict is whether a publication lost to another replica's, which
// a caller tries again from that replica's state.
func isConflict(err error) bool {
	var conflict *controlplane.SearchIndexConflictError
	return errors.As(err, &conflict)
}

// publication is the control plane's record of the caller's index, and
// which object it names for this caller's key and model: none when the
// record names an index under another key or model, which this caller
// cannot read.
func (s *Service) publication(ctx context.Context, c caller) (*controlplane.SearchIndexState, string, error) {
	state, err := s.Controlplane.GetSearchIndexState(ctx, store.CallerOf(c.p))
	if err != nil {
		return nil, "", store.FromControlplane(err)
	}
	return state, s.readableObject(state, c), nil
}

// readableObject is the published object when it is sealed under the
// caller's key and built with the current model.
// A same-key object from another model is also readable for its postings:
// read resets its vectors before sharing the decoded index.
func (s *Service) readableObject(state *controlplane.SearchIndexState, c caller) string {
	if state.KeyID != c.kid {
		return ""
	}
	return state.ObjectKey
}
