// Package project defines application identity for service registration and telemetry.
package project

import "os"

// Name is the application name. Set it before starting the application or with
// -ldflags "-X github.com/lwbio/kit/project.Name=my-service".
var Name string

// Version is the application version. Override it with
// -ldflags "-X github.com/lwbio/kit/project.Version=x.y.z".
var Version = "dev"

// ID identifies this application instance and defaults to the hostname.
// Override it before starting the application when a different ID is needed.
var ID, _ = os.Hostname()
