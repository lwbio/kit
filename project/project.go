// Package project defines application identity for service registration and telemetry.
package project

import "os"

// Version is the application version. Override it with
// -ldflags "-X github.com/lwbio/kit/project.Version=x.y.z".
var Version = "dev"

// Identity describes a running application.
type Identity struct {
	Name    string
	Version string
	ID      string
}

// NewIdentity uses the build version and hostname for the named application.
func NewIdentity(name string) Identity {
	host, _ := os.Hostname()
	return Identity{Name: name, Version: Version, ID: host}
}
