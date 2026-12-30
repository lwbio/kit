// Package rpcmeta centralizes headers which cannot be supplied by applications.
package rpcmeta

import "strings"

const (
 User = "x-user-authorization"
 Binding = "x-user-binding-bin"
)

func Reserved(name string) bool {
 name = strings.ToLower(name)
 return name == "authorization" || name == "cookie" || name == "proxy-authorization" || strings.HasPrefix(name,"x-") && name!="x-request-id"
}
