// Package remoteimage fetches public images without forwarding caller metadata.
package remoteimage

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"code.dny.dev/ssrf"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/pages"
)

const (
	maxURLBytes   = 8192
	maxImageBytes = convert.MaxRemoteBytes
	// A host is fetched from over at most maxConnectionsToHost at once.
	maxConnectionsToHost = 8
	maxRedirects         = 3
	fetchTimeout         = 15 * time.Second
	idleTimeout          = time.Minute
	maxHeaderBytes       = 32 << 10
	httpsPort            = 443
	imageContentType     = "image/png"
	gifContentType       = "image/gif"
	imageAccept          = "image/png, image/jpeg, image/webp, image/gif"
	imageUserAgent       = "TinfoilImageFetcher/1.0"
)

type Image struct {
	Bytes       []byte `json:"image_bytes"`
	ContentType string `json:"image_content_type"`
}

type Client struct {
	http *http.Client
}

func New() *Client {
	guard := ssrf.New(ssrf.WithPorts(httpsPort))
	dialer := &net.Dialer{Timeout: fetchTimeout, Control: guard.Safe}
	return &Client{
		http: &http.Client{
			Timeout:       fetchTimeout,
			CheckRedirect: checkRedirect,
			Transport: &http.Transport{
				DialContext:            dialer.DialContext,
				ForceAttemptHTTP2:      true,
				DisableCompression:     true,
				MaxConnsPerHost:        maxConnectionsToHost,
				MaxIdleConns:           maxConnectionsToHost,
				MaxIdleConnsPerHost:    maxConnectionsToHost,
				IdleConnTimeout:        idleTimeout,
				MaxResponseHeaderBytes: maxHeaderBytes,
			},
		},
	}
}

func imageURL(raw string) (*url.URL, error) {
	if len(raw) > maxURLBytes {
		return nil, errors.New("the image URL is too long")
	}
	normalized, err := pages.NormalizeURL(raw)
	if err != nil {
		return nil, err
	}
	target, err := url.Parse(normalized)
	if err != nil || target.Scheme != "https" || target.Port() != "" && target.Port() != strconv.Itoa(httpsPort) {
		return nil, errors.New("images require HTTPS on its standard port")
	}
	return target, nil
}

func imageHeaders() http.Header {
	return http.Header{"Accept": {imageAccept}, "User-Agent": {imageUserAgent}}
}

func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) > maxRedirects {
		return errors.New("too many image redirects")
	}
	target, err := imageURL(req.URL.String())
	if err != nil {
		return err
	}
	req.URL, req.Header = target, imageHeaders()
	return nil
}

// Fetch returns a bounded PNG copy, which the image converter makes.
// Decoding drops active formats and metadata; an animated image contributes
// only its first frame.
// Clients opting into animation receive a re-encoded GIF for GIF sources.
func (c *Client) Fetch(ctx context.Context, rawURL string, animated bool) (*Image, error) {
	target, err := imageURL(rawURL)
	if err != nil {
		return nil, api.Err(400, "BAD_REQUEST", "The image URL is not allowed")
	}
	unavailable := api.Err(502, "UPSTREAM_REFUSED", "The image could not be loaded")
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, unavailable
	}
	request.Header = imageHeaders()
	response, err := c.http.Do(request)
	if err != nil {
		return nil, unavailable
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.ContentLength > maxImageBytes {
		return nil, unavailable
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxImageBytes+1))
	defer clear(body)
	if err != nil || len(body) == 0 || len(body) > maxImageBytes {
		return nil, unavailable
	}
	contentType, encode := imageContentType, convert.Remote
	switch http.DetectContentType(body) {
	case gifContentType:
		if animated {
			contentType, encode = gifContentType, convert.RemoteGIF
		}
	case imageContentType, "image/jpeg", "image/webp":
	default:
		return nil, unavailable
	}
	encoded, err := encode(ctx, body)
	if errors.Is(err, convert.ErrBusy) {
		return nil, api.AtCapacity()
	}
	if err != nil {
		return nil, unavailable
	}
	return &Image{Bytes: encoded, ContentType: contentType}, nil
}
