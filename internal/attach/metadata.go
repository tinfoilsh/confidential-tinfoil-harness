package attach

import (
	"context"
	"net/http"
	"time"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/remoteimage"
)

// Pages reads what a link preview shows of a page, and a site's favicon.
type Pages interface {
	Details(ctx context.Context, url string) (*pages.Details, error)
	Favicon(ctx context.Context, url string) (*pages.Favicon, error)
}

type Images interface {
	Fetch(context.Context, string) (*remoteimage.Image, error)
}

// A remote image takes one of imageResponses from when its caller is known
// until its answer is written: an image fetched and the PNG made of it,
// about 30 MiB at most, so together they hold under 2 GiB. A caller takes
// at most a quarter of them, so one whose images come from a slow host, or
// who reads the answers slowly, holds no more. A request waits up to
// imageResponseWait for one, so a burst of images queues.
var imageResponses = api.Slots{All: 64, PerCaller: 16}

const (
	imageResponseWait = 2 * time.Second
	// maxImageRequest bounds an image's request, which names one URL.
	maxImageRequest = 16 << 10
)

// HandleImage fetches an image from the web for a caller with chat access,
// as a PNG made of it, so its client never reveals itself to the image's
// host.
func (at *Service) HandleImage(w http.ResponseWriter, r *http.Request) {
	p, err := at.Auth.Caller(r, true)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	body, err := api.ReadBody(w, r, maxImageRequest)
	defer clear(body)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	var in PageRequest
	if err := api.DecodeBody(body, &in); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if err := in.Validate(); err != nil {
		api.Respond(w, nil, err)
		return
	}
	if credential, err := at.Auth.Inference(r.Context(), p); err != nil {
		api.Respond(w, nil, auth.WithQuota(p, credential.Limit, err))
		return
	}
	release, err := imageResponses.Take(r.Context(), p.Scope(), imageResponseWait)
	if err != nil {
		api.Respond(w, nil, err)
		return
	}
	defer release()
	image, err := at.Images.Fetch(r.Context(), in.URL)
	api.Respond(w, image, err)
}

// Favicon reads a site's favicon for a caller with chat access.
func (at *Service) Favicon(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *PageRequest) (any, error) {
	if _, err := at.Auth.Inference(ctx, p); err != nil {
		return nil, err
	}
	return at.Pages.Favicon(ctx, in.URL)
}

// LinkPreview reads a page's details for a link preview that holds none, as
// the previous web client's did, for a caller with chat access.
func (at *Service) LinkPreview(ctx context.Context, p *auth.Principal, _ auth.ContentKey, in *PageRequest) (any, error) {
	if _, err := at.Auth.Inference(ctx, p); err != nil {
		return nil, err
	}
	return at.LinkDetails(ctx, in.URL)
}

// LinkDetails are a page's details, as a link preview shows them.
func (at *Service) LinkDetails(ctx context.Context, url string) (any, error) {
	details, err := at.Pages.Details(ctx, url)
	if err != nil {
		return nil, err
	}
	return api.Object{"url": url, "title": details.Title, "description": details.Description, "siteName": details.SiteName, "image": details.Image}, nil
}
