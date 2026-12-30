// Package actor carries audit snapshots, never authentication evidence.
package actor

import (
	"encoding/base64"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lwbio/kit/actor/actorpb"

	"google.golang.org/protobuf/proto"
)

type ActorType string

const (
	ActorUser    ActorType = "user"
	ActorService ActorType = "service"
	ActorSystem  ActorType = "system"
	ActorHeader            = "x-actor"
)

// Actor is an audit snapshot, never an authorization credential.
type Actor struct {
	Type                      ActorType
	ID, Name, TenantID, AppID string
}

type ActorOption func(*Actor)

func WithActorName(v string) ActorOption     { return func(a *Actor) { a.Name = v } }
func WithActorAppID(v string) ActorOption    { return func(a *Actor) { a.AppID = v } }
func WithActorTenantID(v string) ActorOption { return func(a *Actor) { a.TenantID = v } }
func actorOf(kind ActorType, id string, opts []ActorOption) Actor {
	var a Actor
	for _, o := range opts {
		o(&a)
	}
	a.Type = kind
	a.ID = id
	return a
}

func UserActor(id string, opts ...ActorOption) Actor    { return actorOf(ActorUser, id, opts) }
func ServiceActor(id string, opts ...ActorOption) Actor { return actorOf(ActorService, id, opts) }
func SystemActor(id string, opts ...ActorOption) Actor  { return actorOf(ActorSystem, id, opts) }
func (a Actor) Valid() bool {
	if a.Type != ActorUser && a.Type != ActorService && a.Type != ActorSystem || !validID(a.ID) {
		return false
	}
	for _, s := range []string{a.Name, a.TenantID, a.AppID} {
		if len(s) > 512 || !utf8.ValidString(s) || strings.IndexFunc(s, unicode.IsControl) >= 0 {
			return false
		}
	}
	return true
}

// String is for logs only.
func (a Actor) String() string {
	if !a.Valid() {
		return ""
	}
	return string(a.Type) + ":" + a.ID
}

func (a Actor) Encode() string {
	if !a.Valid() {
		return ""
	}
	data, err := proto.Marshal(&actorpb.Actor{Type: string(a.Type), Id: a.ID, Name: a.Name, TenantId: a.TenantID, AppId: a.AppID})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func ParseActor(raw string) (Actor, bool) {
	if len(raw) == 0 || len(raw) > 3072 {
		return Actor{}, false
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	var msg actorpb.Actor
	if err != nil || proto.Unmarshal(data, &msg) != nil {
		return Actor{}, false
	}
	a := Actor{ActorType(msg.Type), msg.Id, msg.Name, msg.TenantId, msg.AppId}
	if !a.Valid() {
		return Actor{}, false
	}
	return a, true
}

func validID(id string) bool {
	return id != "" && len(id) <= 512 && strings.TrimSpace(id) == id && utf8.ValidString(id) && strings.IndexFunc(id, unicode.IsControl) < 0
}
