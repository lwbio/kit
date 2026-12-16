// Inspect the identity supplied to a Kratos application.
package main

import (
	"fmt"

	"github.com/go-kratos/kratos/v3"
	"github.com/lwbio/kit/project"
)

func main() {
	if project.Name == "" {
		project.Name = "inventory"
	}
	app := kratos.New(kratos.Name(project.Name), kratos.Version(project.Version), kratos.ID(project.ID))
	fmt.Printf("name=%s version=%s instance=%s\n", app.Name(), app.Version(), app.ID())
}
