// Command kit-contract generates a manifest from a Buf descriptor set or merges service manifests.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	pb "github.com/lwbio/kit/authz/authzpb"
	"github.com/lwbio/kit/authz/contract"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func main() {
	result, err := run(os.Args[1:])
	if err == nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		err = enc.Encode(result)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) (any, error) {
	if len(args) == 4 && args[0] == "generate" {
		raw, err := os.ReadFile(args[3])
		if err != nil {
			return nil, err
		}
		set := new(descriptorpb.FileDescriptorSet)
		if err = proto.Unmarshal(raw, set); err != nil {
			return nil, err
		}
		files, err := protodesc.NewFiles(set)
		if err != nil {
			return nil, err
		}
		var catalog protoreflect.FileDescriptor
		var services []protoreflect.ServiceDescriptor
		files.RangeFilesByPackage(protoreflect.FullName(args[2]), func(f protoreflect.FileDescriptor) bool {
			if proto.HasExtension(f.Options(), pb.E_PermissionCatalog) {
				if catalog != nil {
					err = fmt.Errorf("multiple catalogs in %s", args[2])
					return false
				}
				catalog = f
			}
			for i := 0; i < f.Services().Len(); i++ {
				services = append(services, f.Services().Get(i))
			}
			return true
		})
		if err != nil {
			return nil, err
		}
		return contract.Generate(args[1], catalog, services...)
	}
	if len(args) > 1 && args[0] == "merge" {
		inputs := map[string]*contract.Manifest{}
		for _, arg := range args[1:] {
			id, path, ok := strings.Cut(arg, "=")
			if !ok || inputs[id] != nil {
				return nil, fmt.Errorf("invalid or duplicate input %s", arg)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return nil, err
			}
			// A legacy Identity manifest also carries a flat bootstrap directory.
			// Never consume its scopes or trust it as a source of definitions.
			var m struct {
				contract.Manifest
				Legacy json.RawMessage `json:"permissions"`
			}
			d := json.NewDecoder(bytes.NewReader(raw))
			d.DisallowUnknownFields()
			if !json.Valid(raw) {
				return nil, fmt.Errorf("invalid JSON in %s", path)
			}
			if err = d.Decode(&m); err != nil {
				return nil, err
			}
			inputs[id] = &m.Manifest
		}
		return contract.Merge(inputs)
	}
	return nil, fmt.Errorf("usage: kit-contract generate SERVICE PACKAGE DESCRIPTORS | merge SERVICE=FILE ...")
}
