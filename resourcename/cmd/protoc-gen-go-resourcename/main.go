package main

import (
	"os"

	"github.com/lwbio/kit/resourcename"
	"google.golang.org/protobuf/compiler/protogen"
)

func main() {
	protogen.Options{}.Run(func(p *protogen.Plugin) error {
		return resourcename.Generate(p, os.Stderr)
	})
}
