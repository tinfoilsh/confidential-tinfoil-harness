package attach

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"slices"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

// ModelCopies gives each image of an upgraded chat the copy and thumbnail an
// upload makes in place of its original, which its client keeps from the old
// chat.
func ModelCopies(ctx context.Context, t *domain.Thread) {
	t.EachAttachment(func(a *domain.Attachment) error {
		if a.IsImage() && a.Base64 != "" {
			ModelImageCopy(ctx, a)
		}
		return nil
	})
}

// ModelImageCopy gives an image the copy and thumbnail an upload makes in
// place of its original. An image that does not decode keeps no bytes, since
// no model reads it.
func ModelImageCopy(ctx context.Context, a *domain.Attachment) {
	original, err := base64.StdEncoding.DecodeString(a.Base64)
	a.Base64 = ""
	if err != nil {
		return
	}
	resized, thumb, err := ResizeImage(ctx, original)
	clear(original)
	if err == nil {
		a.Base64, a.Thumbnail = base64.StdEncoding.EncodeToString(resized), base64.StdEncoding.EncodeToString(thumb)
	}
}

// heicBrands are the file type brands of HEVC-coded HEIF.
var heicBrands = strings.Fields("heic heix heim heis hevc hevx hevm hevs")

// isHEIC reports whether data opens with a file type box that names a HEIC
// brand, as its major brand or a compatible one.
func isHEIC(data []byte) bool {
	if len(data) < 16 || string(data[4:8]) != "ftyp" {
		return false
	}
	// A box's size is 32 bits, or 1 there and 64 bits after its type, or 0
	// when the box runs to the end of the file. Its brands follow.
	size, brands := uint64(binary.BigEndian.Uint32(data)), 8
	switch size {
	case 1:
		size, brands = binary.BigEndian.Uint64(data[8:16]), 16
	case 0:
		size = uint64(len(data))
	}
	size = min(size, uint64(len(data)))
	for i := brands; uint64(i)+4 <= size; i += 4 {
		// The minor version follows the major brand.
		if i != brands+4 && slices.Contains(heicBrands, string(data[i:i+4])) {
			return true
		}
	}
	return false
}
