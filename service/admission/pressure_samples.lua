local prefix=KEYS[1]
local t=redis.call('TIME');local now=t[1]*1000+math.floor(t[2]/1000)
local bucket=math.floor(now/10000)*10000
local epoch=ARGV[4]
local root=prefix..'pressure:'..epoch..':'
local key=root..bucket
redis.call('HSET',root..'workers',ARGV[1],now)
redis.call('EXPIRE',root..'workers',900)
redis.call('SET',root..'started',now,'NX')
local workerValues=redis.call('HGETALL',root..'workers')
for i=1,#workerValues,2 do
 if tonumber(workerValues[i+1])<=now-15000 then
  redis.call('HDEL',root..'workers',workerValues[i])
  redis.call('HINCRBY',key,'gaps',1)
  redis.call('EXPIRE',key,900)
 end
end
local gap=tonumber(ARGV[2])
if gap>0 then redis.call('HINCRBY',key,'gaps',gap);redis.call('EXPIRE',key,900) end
if ARGV[3]=='' then return now end
local e=cjson.decode(ARGV[3])
local dim=e.channel..':'..e.bucket..':'..tostring(e.stream)
redis.call('ZREMRANGEBYSCORE',root..'dimensions','-inf',now-900000)
 if not redis.call('ZSCORE',root..'dimensions',dim) and redis.call('ZCARD',root..'dimensions')>=256 then
 redis.call('HINCRBY',key,'gaps',1);redis.call('EXPIRE',key,900);return now
end
redis.call('ZADD',root..'dimensions',now,dim)
redis.call('ZREMRANGEBYSCORE',root..'dimensions','-inf',now-900000)
redis.call('EXPIRE',root..'dimensions',900)
local field=dim..':'
if e.kind=='start' then
 if redis.call('ZCARD',root..'inflight')>=10000 then redis.call('HINCRBY',key,'gaps',1)
 else redis.call('ZADD',root..'inflight','NX',now,e.id);redis.call('HSET',root..'attempts',e.id,dim) end
 redis.call('HINCRBY',key,field..'started',1)
else
 if not redis.call('SET',root..'done:'..e.id,'1','NX','EX',900) then return now end
 redis.call('ZREM',root..'inflight',e.id);redis.call('HDEL',root..'attempts',e.id)
 redis.call('HINCRBY',key,field..'completed',1)
 redis.call('HINCRBY',key,field..e.outcome,1)
 redis.call('HINCRBY',key,'evidence',1)
 local limits={100,250,500,1000,2000,5000,10000,20000,30000,60000,120000,300000,600000,3600000,86400000}
 local function hist(name,v)
  if not v or v==cjson.null then return end
  local bin=#limits+1
  for i,limit in ipairs(limits) do if v<=limit then bin=i;break end end
  redis.call('HINCRBY',key,field..name..':'..bin,1)
  redis.call('HINCRBY',key,field..name..'_count',1)
 end
 hist('latency',e.latency_ms);hist('protocol',e.protocol_ms);hist('content',e.content_ms)
 if e.outcome=='success' and e.output_tokens and e.output_tokens~=cjson.null and e.output_tokens>=0 and e.output_tokens<=2147483647 then
  redis.call('HINCRBY',key,field..'output_tokens',e.output_tokens);redis.call('HINCRBY',key,field..'usage_count',1)
 end
end
redis.call('EXPIRE',key,900)
-- Stuck attempts remain visible as unknown, never release scheduling permits.
redis.call('EXPIRE',root..'inflight',900);redis.call('EXPIRE',root..'attempts',900)
return now
