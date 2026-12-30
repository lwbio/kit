package httpsapi

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/grpc-ecosystem/grpc-gateway/v2/utilities"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type route struct {
	method, verb, path, body string
}

// Transcode only declared unary bindings. Every transport enters the same
// gRPC interceptor chain. Streams use HTTP/2 and native gRPC framing.
func (g *gateway) registerREST() error {
	mux := runtime.NewServeMux()
	var routes []route
	for method, md := range g.methods {
		if md.IsStreamingClient() || md.IsStreamingServer() {
			continue
		}
		rule, _ := proto.GetExtension(md.Options(), annotations.E_Http).(*annotations.HttpRule)
		if rule == nil {
			continue
		}
		for _, r := range append([]*annotations.HttpRule{rule}, rule.AdditionalBindings...) {
			for verb, path := range map[string]string{"GET": r.GetGet(), "POST": r.GetPost(), "PUT": r.GetPut(), "PATCH": r.GetPatch(), "DELETE": r.GetDelete()} {
				if path != "" {
					routes = append(routes, route{method, verb, path, r.Body})
				}
			}
		}
	}
	// ServeMux tries the last registered pattern first. Prefer literal paths.
	sort.Slice(routes, func(i, j int) bool {
		a, b := routes[i], routes[j]
		if n, m := strings.Count(a.path, "{"), strings.Count(b.path, "{"); n != m {
			return n > m
		}
		if len(a.path) != len(b.path) {
			return len(a.path) < len(b.path)
		}
		return a.path < b.path
	})
	seen := map[string]bool{}
	for _, rt := range routes {
		key := rt.verb + " " + rt.path
		if seen[key] {
			return fmt.Errorf("ambiguous HTTPS route %s", key)
		}
		seen[key] = true
		err := mux.HandlePath(rt.verb, rt.path, func(w http.ResponseWriter, r *http.Request, params map[string]string) {
			msg := dynamicpb.NewMessage(g.methods[rt.method].Input())
			if err := bindREST(w, r, rt.body, params, msg); err != nil {
				http.Error(w, "invalid request", 400)
				return
			}
			raw, err := protojson.Marshal(msg)
			if err != nil {
				w.WriteHeader(400)
				return
			}
			g.writeUnary(w, r, rt.method, raw)
		})
		if err != nil {
			return err
		}
	}
	g.rest = mux
	return nil
}

func bindREST(w http.ResponseWriter, r *http.Request, body string, params map[string]string, msg *dynamicpb.Message) error {
	if body != "" {
		typ, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
		if typ != "application/json" && r.ContentLength != 0 {
			return errors.New("expected JSON")
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<20))
		if err != nil {
			return err
		}
		var target proto.Message = msg
		if body != "*" {
			f := msg.Descriptor().Fields().ByName(protoreflect.Name(body))
			if f == nil || f.Message() == nil || f.IsList() || f.IsMap() {
				return errors.New("unsupported body")
			}
			target = msg.Mutable(f).Message().Interface()
		}
		if len(raw) > 0 {
			if err = protojson.Unmarshal(raw, target); err != nil {
				return err
			}
		}
	}
	if r.URL.RawQuery != "" {
		if body == "*" {
			return errors.New("query with full body")
		}
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return err
		}
		var filter [][]string
		if body != "" {
			filter = append(filter, strings.Split(body, "."))
		}
		for key := range params {
			filter = append(filter, strings.Split(key, "."))
		}
		if err = runtime.PopulateQueryParameters(msg, q, utilities.NewDoubleArray(filter)); err != nil {
			return err
		}
	}
	for name, value := range params {
		if err := runtime.PopulateFieldFromPath(msg, name, value); err != nil {
			return err
		}
	}
	return nil
}
