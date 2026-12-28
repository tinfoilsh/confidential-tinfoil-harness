package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/bunker"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/convert"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
)

const (
	bunkerViewImageTool = domain.BunkerViewImageTool
	// MaxBunkerViewImage bounds an image file read by bunker_view_image,
	// matching convert.MaxImageBytes (the image converter's input limit).
	MaxBunkerViewImage = convert.MaxImageBytes
	// maxBunkerViewedImagesPerRound bounds how many images bunker_view_image
	// may inject in a single tool round.
	maxBunkerViewedImagesPerRound = 8
	bunkerImageLabelPrefix        = "Image from Tinfoil Bunker ("
)

const bunkerVisionInstructions = "When you generate visual output such as charts, diagrams, slides, or PDFs, or need to inspect a specific page or figure from a document in the Bunker, render it to an image and call bunker_view_image to check the visual result before exporting or answering."

var bunkerViewImageDeclaration = api.Raw(api.Object{"type": "function", "function": api.Object{
	"name": bunkerViewImageTool,
	"description": "Inspect an image file from this chat's working directory, a read-only chat upload under " + bunker.SandboxUploadsDir + " or a project file under " + bunker.SandboxProjectDir + " so you can see it visually on the next step. Inputs load automatically. " +
		"Use this to verify charts, plots, rendered PDF pages, slides, or cropped figures before answering or calling bunker_export. " +
		"The image is shown to you temporarily for inspection and is not attached to your reply or saved in chat history; call bunker_export to deliver a file to the user. " +
		fmt.Sprintf("A file may be at most %d MB. ", MaxBunkerViewImage>>20) +
		"The result is JSON with path, fileName, size in bytes, tiles, and width/height when shown as one image.",
	"parameters": api.Object{"type": "object", "properties": api.Object{
		"path":    api.Object{"type": "string", "description": "A working file's relative path or the full path of a read-only file under " + bunker.SandboxUploadsDir + ", " + bunker.SandboxProjectDir + " or " + bunker.SandboxSourcesDir + "."},
		"summary": api.Object{"type": "string", "description": "What image is being inspected, in a few plain words, such as \"Checking the generated revenue chart\" or \"Inspecting page 12 of the report\". No code."},
	}, "required": []string{"path", "summary"}},
}})

// viewedImage is what the model reads of a file bunker_view_image loaded:
// BunkerViewImageResult in the protocol.
type viewedImage struct {
	Path     string `json:"path"`
	FileName string `json:"fileName"`
	Size     int    `json:"size"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	Tiles    int    `json:"tiles"`
}

const (
	missingViewImagePath    = "bunker_view_image needs a path: call it again with the image file's path in the working directory."
	missingViewImageSummary = "bunker_view_image needs a summary: call it again with a few plain words for the user saying what image is being inspected, with no code."
	unsafeViewImagePath     = "The path must name an image file inside the working directory, relative to it."
	noViewImageFile         = "There is no file at %q in the working directory."
	notRegularViewImage     = "%q is not a regular file in the working directory, so it could not be inspected. Pass an image file, not a directory or a link outside the working directory."
	viewImageTooLarge       = "The image file is larger than %d MB, so it could not be inspected. Render or resize it smaller first."
	unreadableViewImage     = "The file at %q could not be decoded as a supported image within the pixel limit. Render it as PNG or JPEG first."
	tooManyViewedImages     = "Too many images inspected in one step; inspect at most %d images per turn."
)

func callBunkerViewImage(ctx context.Context, out *Stream, set *Toolset, call ToolCall) json.RawMessage {
	var args struct {
		Path    string `json:"path"`
		Summary string `json:"summary"`
	}
	_ = json.Unmarshal([]byte(domain.HistoryArgs(call.Args)), &args)
	var result any
	switch {
	case strings.TrimSpace(args.Path) == "":
		result = bunkerToolFailure{Error: missingViewImagePath}
	case strings.TrimSpace(args.Summary) == "":
		result = bunkerToolFailure{Error: missingViewImageSummary}
	default:
		set.mu.Lock()
		over := set.viewedImages >= maxBunkerViewedImagesPerRound
		set.mu.Unlock()
		if over {
			result = bunkerToolFailure{Error: fmt.Sprintf(tooManyViewedImages, maxBunkerViewedImagesPerRound)}
		} else {
			var msg json.RawMessage
			result, msg = set.bunker.viewImage(ctx, args.Path)
			if msg != nil {
				set.mu.Lock()
				set.images = append(set.images, msg)
				set.viewedImages++
				set.mu.Unlock()
			}
		}
	}
	return answerBunkerCall(out, call, encodeCompact(result), set.bunker.metadata(nil))
}

// projectViewPath checks whether requested names a mounted read-only project
// file under /workspace/project/<name>, returning its plain mount name.
func inputViewPath(requested, dir string) (string, bool) {
	trimmed := strings.TrimSpace(requested)
	rest, ok := strings.CutPrefix(trimmed, dir+"/")
	if !ok || strings.Contains(rest, "/") {
		return "", false
	}
	clean, err := bunker.CleanPath(rest)
	if err != nil {
		return "", false
	}
	return clean, true
}

// sourceViewPath checks whether requested names a read-only archived research
// source file under /workspace/sources/<name>, returning its plain filename.
func sourceViewPath(requested string) (string, bool) {
	return inputViewPath(requested, bunker.SandboxSourcesDir)
}

func (b *runBunker) viewImage(ctx context.Context, requested string) (any, json.RawMessage) {
	projectName, isProject := inputViewPath(requested, bunker.SandboxProjectDir)
	uploadName, isUpload := inputViewPath(requested, bunker.SandboxUploadsDir)
	sourceName, isSource := sourceViewPath(requested)
	var name string
	var inputs bashArguments
	switch {
	case isProject:
		name = bunker.SandboxProjectDir + "/" + projectName
		inputs.ProjectFiles = []string{projectName}
	case isUpload:
		name = bunker.SandboxUploadsDir + "/" + uploadName
		inputs.ChatFiles = []string{uploadName}
	case isSource:
		name = bunker.SandboxSourcesDir + "/" + sourceName
	default:
		var ok bool
		name, ok = exportPath(b.chatID, requested)
		if !ok {
			return bunkerToolFailure{Error: unsafeViewImagePath}, nil
		}
	}
	var data []byte
	err := b.use(ctx, func(session bunker.Session) error {
		var (
			file io.ReadCloser
			err  error
		)
		switch {
		case isProject || isUpload:
			mounts, mountErr := b.inputMounts(ctx, session, inputs)
			if errors.Is(mountErr, errProjectSelection) || errors.Is(mountErr, errUploadSelection) {
				return errors.Join(errKept, fs.ErrNotExist)
			}
			if mountErr != nil {
				return mountErr
			}
			found := mounts[0]
			file, err = session.GetProjectFile(ctx, found.CacheKey, found.VersionKey, found.SourceName)
		case isSource:
			file, err = session.GetResearchSource(ctx, b.chatID, sourceName)
		default:
			file, err = session.GetFile(ctx, b.chatID, name)
		}
		if err == nil {
			data, err = io.ReadAll(io.LimitReader(file, MaxBunkerViewImage+1))
			file.Close()
		}
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, bunker.ErrNotFile) {
			return errors.Join(errKept, err)
		}
		return err
	})
	defer clear(data)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return bunkerToolFailure{Error: fmt.Sprintf(noViewImageFile, name)}, nil
	case errors.Is(err, bunker.ErrNotFile):
		return bunkerToolFailure{Error: fmt.Sprintf(notRegularViewImage, name)}, nil
	case err != nil:
		return b.failure(ctx, err, bunkerViewImageTool), nil
	case len(data) > MaxBunkerViewImage:
		return bunkerToolFailure{Error: fmt.Sprintf(viewImageTooLarge, MaxBunkerViewImage>>20)}, nil
	}
	tiles, err := convert.Tiles(ctx, data)
	if err != nil {
		if ctx.Err() != nil {
			return b.failure(ctx, ctx.Err(), bunkerViewImageTool), nil
		}
		return bunkerToolFailure{Error: fmt.Sprintf(unreadableViewImage, name)}, nil
	}
	res := viewedImage{
		Path:     name,
		FileName: path.Base(name),
		Size:     len(data),
		Tiles:    len(tiles),
	}
	if len(tiles) == 1 {
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(tiles[0])); err == nil {
			res.Width, res.Height = cfg.Width, cfg.Height
		}
	}
	return res, bunkerImage(name, tiles)
}

func bunkerImage(name string, tiles [][]byte) json.RawMessage {
	parts := make([]any, 0, len(tiles)+2)
	parts = append(parts, api.Object{"type": "text", "text": bunkerImageLabelPrefix + name + ")."})
	if len(tiles) > 1 {
		parts = append(parts, api.Object{"type": "text", "text": fmt.Sprintf(imagePartsNote, path.Base(name), len(tiles))})
	}
	for _, tile := range tiles {
		parts = append(parts, api.Object{"type": "image_url", "image_url": api.Object{"url": "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(tile)}})
		clear(tile)
	}
	return api.Raw(api.Object{"role": "user", "content": parts})
}

func clearEphemeralImages(messages []json.RawMessage) []json.RawMessage {
	return slices.DeleteFunc(messages, func(raw json.RawMessage) bool {
		var message struct {
			Role    string `json:"role"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		if json.Unmarshal(raw, &message) != nil || message.Role != "user" || len(message.Content) == 0 {
			return false
		}
		label := message.Content[0].Text
		return label == browserScreenshotLabel || strings.HasPrefix(label, bunkerImageLabelPrefix)
	})
}
