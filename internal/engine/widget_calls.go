package engine

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/api"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/auth"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/domain"
	"github.com/tinfoilsh/confidential-tinfoil-harness/internal/inference"
)

func (eng *Engine) widgetResult(ctx context.Context, call ToolCall) (any, error) {
	if call.Name != "render_link_preview" {
		return "[rendered for the user]", nil
	}
	var args api.Object
	if json.Unmarshal([]byte(call.Args), &args) != nil {
		return nil, api.Err(400, "BAD_REQUEST", "Invalid widget arguments")
	}
	return eng.Attachments.LinkDetails(ctx, api.Str(args["url"]))
}

func (eng *Engine) retryWidget(ctx context.Context, r *Run, req *Request, m *inference.Model) error {
	var declaration domain.Widget
	for _, w := range domain.WidgetCatalog() {
		if w.Name == r.retryTarget.block.Name {
			declaration = w
			break
		}
	}
	conversation, err := fitted(ctx, req, false, nil)
	if err != nil {
		return err
	}
	instruction := "Regenerate the arguments for the " + declaration.Name + " widget. Preserve the user's intent and return only JSON matching its schema."
	if reason := r.input.RetryReason; reason != "" {
		instruction += "\n\nThe app could not display the current arguments:\n" + reason
	}
	conversation = append(conversation, api.Raw(api.Object{"role": "user", "content": instruction}))
	payload := api.Object{"model": req.model, "messages": conversation, "user_cache_secret": req.cacheScope, "response_format": api.Object{"type": "json_schema", "json_schema": api.Object{"name": "widget_arguments", "strict": true, "schema": declaration.Schema}}}
	for k, v := range req.params {
		payload[k] = v
	}
	usage := usageForRun(r)
	usage.BillCustomerRequest = true
	content, err := eng.Models.Completion(auth.WithUsage(ctx, usage), m, payload)
	if err != nil {
		return err
	}
	content = domain.WidgetArguments(strings.TrimSpace(content))
	var value any
	if json.Unmarshal([]byte(content), &value) != nil || domain.WidgetFailure(declaration, content) != nil {
		return api.Err(502, "UPSTREAM_REFUSED", "The replacement widget arguments do not match the schema")
	}
	id := r.input.ToolCallID
	// The widget's result is the one a call with these arguments returns.
	var result any
	if declaration.Name == domain.ArtifactWidget {
		shown, _, refused := drawArtifact(ctx, req.artifacts, r.retryTarget.parentID, ToolCall{ID: id, Name: declaration.Name, Args: content})
		if refused != nil {
			return api.Err(502, "UPSTREAM_REFUSED", "The replacement widget arguments revise an artifact this chat cannot revise")
		}
		result = shown
	}
	r.out.callStart(id, declaration.Name, r.retryTarget.parentID)
	r.out.callArgs(id, content)
	r.out.callEnd(id)
	if result == nil {
		if result, err = eng.widgetResult(ctx, ToolCall{ID: id, Name: declaration.Name, Args: content}); err != nil {
			result = api.Object{"error": api.AsError(err).Message}
		}
	}
	r.replacement = domain.ReplacedWidget{Arguments: content, Result: api.Raw(result)}
	r.out.emit(domain.ToolCallResult{MessageID: "msg_" + api.Token(), ToolCallID: id, Role: "tool", Content: r.replacement.Result})
	return nil
}

// replacedWidget is what a retry gives its widget call.
