// Package redis provides shared session storage. Scripts use one hash slot per application.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lwbio/kit/auth/identity"
	flow "github.com/lwbio/kit/auth/login"
	"github.com/lwbio/kit/auth/session"
	r "github.com/redis/go-redis/v9"
)

type Store struct{ db *r.Client }

func NewStore(db *r.Client) *Store { return &Store{db} }

type backend struct {
	*Store
	prefix string
}

func (s *Store) Open(ctx context.Context, ns string) (session.Backend, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("session: missing Redis client")
	}
	if err := s.db.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &backend{s, "kit:auth:session:v2:{" + ns + "}:"}, nil
}

func (b *backend) Close() {}

// The sorted set limits pending attempts per browser. Each attempt has its own TTL.
var save = r.NewScript(`
redis.call("ZREMRANGEBYSCORE",KEYS[1],"-inf",ARGV[1])
if redis.call("ZCARD",KEYS[1])>=tonumber(ARGV[2]) then return 0 end
redis.call("ZADD",KEYS[1],tonumber(ARGV[1])+tonumber(ARGV[3]),KEYS[2])
redis.call("PEXPIRE",KEYS[1],ARGV[3])
redis.call("SET",KEYS[2],ARGV[4],"PX",ARGV[3])
return 1`)
var consume = r.NewScript(`
local v=redis.call("GET",KEYS[2])
redis.call("DEL",KEYS[2])
redis.call("ZREM",KEYS[1],KEYS[2])
return v`)

func (b *backend) loginKeys(k, id string) []string {
	base := b.prefix + "login:" + k
	return []string{base, base + ":" + id}
}

func (b *backend) SaveLogin(ctx context.Context, k, id string, s flow.LoginState) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	ok, err := save.Run(ctx, b.db, b.loginKeys(k, id), time.Now().UnixMilli(), flow.MaxLogins, flow.LoginTTL.Milliseconds(), raw).Int()
	if err != nil {
		return err
	}
	if ok != 1 {
		return errors.New("session: too many login attempts")
	}
	return nil
}

func (b *backend) ConsumeLogin(ctx context.Context, k, id string) (*flow.LoginState, error) {
	raw, err := consume.Run(ctx, b.db, b.loginKeys(k, id)).Text()
	if errors.Is(err, r.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s flow.LoginState
	err = json.Unmarshal([]byte(raw), &s)
	return &s, err
}

// Reverse revocation keys allow a sid-only notification without scanning all sessions.
const helpers = `
local function version(key) return redis.call("GET",key) or "0" end
local function blocked(sid,pair)
 return sid~="" and redis.call("EXISTS",sid,pair)>0
end
local function remove(key)
 local index=redis.call("HGET",key,"index")
 if index then redis.call("ZREM",index,key) end
 redis.call("DEL",key)
end
local function valid(key)
 local e=redis.call("HMGET",key,"user","uv","sub","sv","sid","pair")
 return e[1] and version(e[1])==e[2] and version(e[3])==e[4] and not blocked(e[5],e[6])
end
`

var create = r.NewScript(helpers + `
if blocked(ARGV[1],ARGV[2]) then return 0 end
if ARGV[3]~="" then remove(ARGV[3]) end
local cap=tonumber(ARGV[4])
if cap>0 then
 for _,key in ipairs(redis.call("ZRANGE",KEYS[2],0,-1)) do
  if not valid(key) then redis.call("ZREM",KEYS[2],key) end
 end
 while redis.call("ZCARD",KEYS[2])>=cap do
  remove(redis.call("ZRANGE",KEYS[2],0,0)[1])
 end
end
redis.call("HSET",KEYS[1],"index",KEYS[2],"user",KEYS[3],"uv",version(KEYS[3]),"sub",KEYS[4],"sv",version(KEYS[4]),"sid",ARGV[1],"pair",ARGV[2],"deadline",ARGV[5],"record",ARGV[6])
redis.call("PEXPIRE",KEYS[1],ARGV[7])
redis.call("ZREMRANGEBYSCORE",KEYS[2],"-inf",ARGV[8])
redis.call("ZADD",KEYS[2],ARGV[5],KEYS[1])
redis.call("PEXPIRE",KEYS[2],ARGV[9])
return 1`)

func (b *backend) Create(ctx context.Context, k, previous string, s session.Record, l session.Limits) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	u := b.prefix + "user:" + session.Hash(s.Identity.UserID)
	sub := session.Index(s.Subject.Issuer, s.Subject.ID)
	sid, pair := "", ""
	if s.ProviderSID != "" {
		sid = b.prefix + "sid:" + session.Index(s.Subject.Issuer, s.ProviderSID)
		pair = b.prefix + "pair:" + sub + ":" + session.Index(s.Subject.Issuer, s.ProviderSID)
	}
	if previous != "" {
		previous = b.prefix + "s:" + previous
	}
	keys := []string{b.prefix + "s:" + k, u + ":sessions", u, b.prefix + "sub:" + sub}
	ok, err := create.Run(ctx, b.db, keys, sid, pair, previous, l.MaxSessions, s.Created.Add(l.Absolute).UnixMilli(), raw, l.Idle.Milliseconds(), s.Created.UnixMilli(), l.Absolute.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if ok != 1 {
		return identity.ErrInvalid
	}
	return nil
}

var restore = r.NewScript(helpers + `
if not valid(KEYS[1]) then remove(KEYS[1]); return nil end
local left=tonumber(redis.call("HGET",KEYS[1],"deadline"))-tonumber(ARGV[1])
if left<=0 then remove(KEYS[1]);return nil end
if redis.call("PTTL",KEYS[1])<=tonumber(ARGV[2]) then
 redis.call("PEXPIRE",KEYS[1],math.min(left,tonumber(ARGV[3])))
end
return redis.call("HGET",KEYS[1],"record")`)

func (b *backend) Restore(ctx context.Context, k string, l session.Limits) (*session.Record, error) {
	raw, err := restore.Run(ctx, b.db, []string{b.prefix + "s:" + k}, time.Now().UnixMilli(), (l.Idle - l.Renewal).Milliseconds(), l.Idle.Milliseconds()).Text()
	if errors.Is(err, r.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s session.Record
	err = json.Unmarshal([]byte(raw), &s)
	return &s, err
}

var revoke = r.NewScript(helpers + `remove(KEYS[1]);return 1`)

func (b *backend) Revoke(ctx context.Context, k string) error {
	return revoke.Run(ctx, b.db, []string{b.prefix + "s:" + k}).Err()
}

var bump = r.NewScript(`
redis.call("INCR",KEYS[1])
redis.call("PEXPIRE",KEYS[1],ARGV[1])
return 1`)

func (b *backend) RevokeUser(ctx context.Context, id string, d time.Duration) error {
	return bump.Run(ctx, b.db, []string{b.prefix + "user:" + session.Hash(id)}, d.Milliseconds()).Err()
}

var logout = r.NewScript(`
if not redis.call("SET",KEYS[1],"1","NX","EX",600) then return 0 end
redis.call("INCR",KEYS[2])
redis.call("PEXPIRE",KEYS[2],ARGV[1])
return 1`)

func (b *backend) Logout(ctx context.Context, e identity.LogoutEvent, d time.Duration) error {
	sub := session.Index(e.Issuer, e.Subject)
	sid := session.Index(e.Issuer, e.SessionID)
	key := "sub:" + sub
	if e.SessionID != "" {
		key = "sid:" + sid
		if e.Subject != "" {
			key = "pair:" + sub + ":" + sid
		}
	}
	return logout.Run(ctx, b.db, []string{b.prefix + "seen:" + session.Index(e.Issuer, e.TokenID), b.prefix + key}, d.Milliseconds()).Err()
}

func (b *backend) ActiveSince(ctx context.Context, k string) (time.Time, error) {
	n, err := b.db.Get(ctx, b.prefix+"status:"+k).Int64()
	if errors.Is(err, r.Nil) {
		return time.Time{}, nil
	}
	return time.UnixMilli(n), err
}

func (b *backend) MarkActive(ctx context.Context, k string, d time.Duration) error {
	key := b.prefix + "status:" + k
	if d == 0 {
		return b.db.Del(ctx, key).Err()
	}
	return b.db.Set(ctx, key, time.Now().UnixMilli(), d).Err()
}

func (s *Store) OpenLogin(ctx context.Context, ns string) (flow.Backend, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("login: missing Redis client")
	}
	if err := s.db.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &backend{s, "kit:auth:login:v2:{" + ns + "}:"}, nil
}
