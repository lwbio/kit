package httpsapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Tool describes an explicit projection. Never pass through an entire RPC
// response: a newly added proto field must not silently become model input.
type Tool struct {
	Name, Method, Description string
	Inputs                    map[string]string
	Fixed                     map[string]any
	List                      string
	Fields                    []string
}

func (t Tool) Validate(md protoreflect.MethodDescriptor) error {
	if md == nil || md.IsStreamingClient() || md.IsStreamingServer() || t.Name == "" || len(t.Fields) == 0 {
		return fmt.Errorf("invalid MCP method %s", t.Method)
	}
	for k := range t.Inputs {
		if md.Input().Fields().ByJSONName(k) == nil {
			return fmt.Errorf("%s: invalid input %s", t.Name, k)
		}
	}
	for k := range t.Fixed {
		if md.Input().Fields().ByJSONName(k) == nil {
			return fmt.Errorf("%s: invalid constant %s", t.Name, k)
		}
	}
	output := md.Output()
	if t.List != "" {
		f := output.Fields().ByJSONName(t.List)
		if f == nil || !f.IsList() || f.Message() == nil {
			return fmt.Errorf("%s: invalid list", t.Name)
		}
		output = f.Message()
	}
	for _, path := range t.Fields {
		m := output
		for _, key := range strings.Split(path, ".") {
			if m == nil {
				return fmt.Errorf("%s: invalid projection %s", t.Name, path)
			}
			f := m.Fields().ByJSONName(key)
			if f == nil || (f.IsList() && f.Message() != nil) || f.IsMap() {
				return fmt.Errorf("%s: invalid field %s", t.Name, key)
			}
			m = f.Message()
		}
		if m != nil && m.FullName() != "google.protobuf.Timestamp" {
			return fmt.Errorf("%s: nested output is forbidden", t.Name)
		}
	}
	return nil
}
func (t Tool) project(raw []byte) (map[string]any, error) {
	var src map[string]any
	if err := json.Unmarshal(raw, &src); err != nil {
		return nil, err
	}
	selectFields := func(row map[string]any) map[string]any {
		result := map[string]any{}
		for _, field := range t.Fields {
			var v any = row
			for _, name := range strings.Split(field, ".") {
				obj, _ := v.(map[string]any)
				v = obj[name]
			}
			if v != nil {
				result[field] = v
			}
		}
		return result
	}
	if t.List == "" {
		return selectFields(src), nil
	}
	rows, _ := src[t.List].([]any)
	out := make([]map[string]any, 0, len(rows))
	for _, raw := range rows {
		row, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("unexpected row")
		}
		out = append(out, selectFields(row))
	}
	return map[string]any{t.List: out}, nil
}
func (g *gateway) mcp(w http.ResponseWriter, r *http.Request) {
	allowed, err := g.authorize(r)
	if err != nil || allowed == nil {
		w.WriteHeader(401)
		return
	}
	// Scope discovery and the tool closures to this authenticated request.
	srv := mcp.NewServer(&mcp.Implementation{Name: "service", Version: "1"}, nil)
	for _, t := range g.tools {
		if !allowed(t.Method) {
			continue
		}
		props := map[string]any{}
		for k, kind := range t.Inputs {
			props[k] = map[string]string{"type": kind}
		}
		schema := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
		srv.AddTool(&mcp.Tool{Name: t.Name, Description: t.Description, InputSchema: schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			args := map[string]any{}
			if len(req.Params.Arguments) > 0 {
				if json.Unmarshal(req.Params.Arguments, &args) != nil || args == nil {
					return nil, errors.New("invalid arguments")
				}
			}
			for key, v := range args {
				switch t.Inputs[key] {
				case "string":
					if _, ok := v.(string); !ok {
						return nil, errors.New("expected string")
					}
				case "integer":
					if n, ok := v.(float64); !ok || n != math.Trunc(n) || math.Abs(n) > 9007199254740991 {
						return nil, errors.New("expected integer")
					}
				default:
					return nil, errors.New("unknown argument")
				}
			}
			for k, v := range t.Fixed {
				args[k] = v
			}
			body, err := json.Marshal(args)
			if err != nil {
				return nil, errors.New("invalid arguments")
			}
			raw, err := g.invoke(r.WithContext(ctx), t.Method, body)
			if err != nil {
				return nil, errors.New("RPC denied or unavailable")
			}
			result, err := t.project(raw)
			if err != nil {
				return nil, errors.New("unavailable")
			}
			text, _ := json.Marshal(result)
			return &mcp.CallToolResult{StructuredContent: result, Content: []mcp.Content{&mcp.TextContent{Text: string(text)}}}, nil
		})
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}).ServeHTTP(w, r)
}
