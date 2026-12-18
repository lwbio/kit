package redis

import "github.com/redis/go-redis/v9"

// KEYS are the task owner, batch record and last completion watermark.
// Return an attempt number, zero for a terminal batch or negative wait in us.
var claim = redis.NewScript(`
local clock=redis.call('TIME')
local now=clock[1]*1000000+clock[2]
local ttl,start,deadline=tonumber(ARGV[3]),tonumber(ARGV[4]),tonumber(ARGV[5])
if now<start then return now-start end
if deadline>0 and now>=deadline then return 0 end
local held=redis.call('GET',KEYS[1])
if ttl>0 then
  -- A replica waking late must also skip a tick that overlapped the prior run.
  local last=redis.call('GET',KEYS[3])
  -- The owner is a UUID followed by a colon and the full batch identifier.
  if (held and string.match(held,'^[^:]+:(.*)$')~=ARGV[8])
    or (last and tonumber(last)>=start and redis.call('HGET',KEYS[2],'attempts')==false) then
    redis.call('HSET',KEYS[2],'done',1)
    redis.call('PEXPIRE',KEYS[2],ARGV[3])
    return 0
  end
end
if held then return -math.max(1,redis.call('PTTL',KEYS[1])*1000) end
if ARGV[7]=='1' then
  redis.call('SET',KEYS[1],ARGV[1],'PX',ARGV[2])
  return 1
end
if redis.call('HGET',KEYS[2],'done') then return 0 end
local attempts=tonumber(redis.call('HGET',KEYS[2],'attempts') or '0')
if attempts>tonumber(ARGV[6]) then return 0 end
local retry=tonumber(redis.call('HGET',KEYS[2],'retry') or '0')
if retry>now then return now-retry end
redis.call('HINCRBY',KEYS[2],'attempts',1)
if ttl>0 then redis.call('PEXPIRE',KEYS[2],ARGV[3]) end
redis.call('SET',KEYS[1],ARGV[1],'PX',ARGV[2])
return attempts+1
`)

var renew = redis.NewScript(`
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
return redis.call('PEXPIRE',KEYS[1],ARGV[2])
`)

var finish = redis.NewScript(`
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
local clock=redis.call('TIME')
local now=clock[1]*1000000+clock[2]
if tonumber(ARGV[5])>0 then
  redis.call('SET',KEYS[3],string.format('%.0f',now),'PX',ARGV[5])
end
if redis.call('HEXISTS',KEYS[2],'attempts')==1 then
  if ARGV[2]=='1' then
    redis.call('HSET',KEYS[2],'done',1)
  elseif ARGV[3]=='1' then
    redis.call('HINCRBY',KEYS[2],'attempts',-1)
  else
    redis.call('HSET',KEYS[2],'retry',string.format('%.0f',now+tonumber(ARGV[4])))
  end
end
redis.call('DEL',KEYS[1])
return 1
`)
