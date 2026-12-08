-- v2: exact dynamic ranking at a single Redis timestamp. No bodies/keys in Redis.
local prefix = KEYS[1]
local cfg = cjson.decode(ARGV[1])
local action, id = ARGV[2], ARGV[3]
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local queue, expiry, running, meta = prefix..'queue', prefix..'expiry', prefix..'running', prefix..'meta'
local keyCounts, userCounts = prefix..'keys', prefix..'users'
local function emit(kind, member, m, outcome)
 if m.bypass then return end
 local e = {}
 for k,v in pairs(m) do e[k]=v end
 e.id, e.type, e.at_ms, e.outcome = member, kind, now, outcome
 e.epoch = redis.call('GET',prefix..'telemetry_epoch')
 e.wait_ms = math.max(0,(m.granted or now)-(m.enqueued or now))
 -- Telemetry cannot invalidate an already completed admission decision.
 local result
 local size=redis.pcall('XLEN',prefix..'events')
 if type(size)=='table' and size.err then result=size
 elseif size>=200000 then result={err='telemetry capacity exceeded'}
 else result = redis.pcall('XADD', prefix..'events', '*', 'data', cjson.encode(e)) end
 if type(result)=='table' and result.err then redis.pcall('INCR',prefix..'telemetry_gaps') end
end
local function sample(m, outcome, elapsed)
 local key = prefix..'stats:'..math.floor(now / 3600000)
 local field = m.priority..':'..m.bucket..':'..outcome..':'
 redis.pcall('HINCRBY', key, field..'count', 1)
 redis.pcall('HINCRBY', key, field..'wait_ms', math.max(0, elapsed))
 local limits = {100,500,1000,2000,5000,10000,30000,60000,120000,300000,600000}
 local bin = #limits + 1
 for i, limit in ipairs(limits) do if elapsed <= limit then bin = i; break end end
 redis.pcall('HINCRBY', key, field..'hist:'..bin, 1)
 redis.pcall('EXPIRE', key, cfg.retention_days * 86400)
end
local function dequeue(member, m, outcome)
 redis.call('ZREM', queue, member)
 redis.call('ZREM', expiry, member)
 for _, entry in ipairs({{keyCounts,m.token},{userCounts,m.user}}) do
  if redis.call('HINCRBY', entry[1], tostring(entry[2]), -1) <= 0 then redis.call('HDEL', entry[1], tostring(entry[2])) end
 end
 if outcome then
  sample(m, outcome, now - m.enqueued)
  if outcome~='admitted' then emit('queue_wait_ended',member,m,outcome) end
 end
end
-- Observation is strictly read-only, including expired waiting entries.
if action == 'inspect' then
 return {redis.call('ZCARD', queue), redis.call('ZCARD', running), redis.call('ZCOUNT', running, '-inf', now), now}
end
-- Epoch separates stream identities across a Redis restore/reset.
redis.call('SET',prefix..'telemetry_epoch',ARGV[14],'NX')
-- Lifecycle operations remain valid across policy publication.
if action == 'cancel' or action == 'release' or action == 'reclaim' or action == 'renew' then
 local raw = redis.call('HGET', meta, id)
 if not raw then return {0,0,0,now} end
 local m = cjson.decode(raw)
 if action == 'renew' then
  if m.state~='running' or tonumber(redis.call('ZSCORE',running,id) or 0)<=now then return {-6,0,0,now} end
  redis.call('ZADD',running,now+cfg.lease_seconds*1000,id)
  return {1,0,m.granted-m.enqueued,now}
 end
 if action == 'reclaim' and (m.state ~= 'running' or tonumber(redis.call('ZSCORE', running, id) or now) > now) then return {-5,0,0,now} end
 if m.state == 'waiting' then dequeue(id, m, ARGV[4])
 else
  redis.call('ZREM', running, id)
  if action == 'release' and not m.bypass then
   local key = prefix..'stats:'..math.floor(now / 3600000)
   redis.pcall('HINCRBY', key, 'service_count', 1)
   redis.pcall('HINCRBY', key, 'service_ms', math.max(0, now - m.granted))
   redis.pcall('EXPIRE', key, cfg.retention_days * 86400)
  end
  local kind='permit_cancelled'
  if action=='release' then kind='permit_released' elseif action=='reclaim' then kind='permit_reclaimed' end
  emit(kind,id,m,ARGV[4])
 end
 redis.call('HDEL', meta, id)
 return {1,0,0,now}
end
-- Bound cleanup; expired candidates are also excluded by ranking.
for _, member in ipairs(redis.call('ZRANGEBYSCORE', expiry, '-inf', now, 'LIMIT', 0, 128)) do
 local raw = redis.call('HGET', meta, member)
 if raw then
  local m = cjson.decode(raw)
  dequeue(member, m, m.deadline <= now and 'queue_timeout' or 'client_lost')
  redis.call('HDEL', meta, member)
 else redis.call('ZREM', queue, member); redis.call('ZREM', expiry, member) end
end
-- Model configurations are monotonic. New work stops while the old generation
-- drains; existing polls use the active capacity, never the proposed capacity.
local safetyKey = prefix..'policy'
if cfg.model_name then
 local control=prefix..'model_control'
 local desiredRaw=redis.call('HGET',control,'desired')
 local desired=desiredRaw and cjson.decode(desiredRaw) or nil
 local revision=cfg.model_revision or 0
 if not desired or revision>(desired.model_revision or 0) then
  redis.call('HSET',control,'desired',ARGV[1],'fingerprint',ARGV[4])
  desiredRaw,desired=ARGV[1],cfg
 elseif revision==(desired.model_revision or 0) and (redis.call('HGET',control,'fingerprint')~=ARGV[4] or (desired.model_enabled or false)~=(cfg.model_enabled or false)) then
  return {-4,0,0,now}
 end
 local activeRaw=redis.call('HGET',control,'active')
 local active=activeRaw and cjson.decode(activeRaw) or nil
 local pending=not active or activeRaw~=desiredRaw
 if pending and redis.call('ZCARD',queue)==0 and redis.call('ZCARD',running)==0 then
  redis.call('HSET',control,'active',desiredRaw,'active_fingerprint',redis.call('HGET',control,'fingerprint'))
  redis.call('SET',safetyKey,redis.call('HGET',control,'fingerprint'))
  activeRaw,active,pending=desiredRaw,desired,false
 end
 if action=='configure' then return {active and (active.model_revision or 0) or -1,desired.model_revision or 0,pending and 1 or 0,now} end
 local existing=redis.call('HGET',meta,id)
 if not existing then
  if pending then return {-7,0,0,now} end
  if (active.model_revision or 0)~=revision or redis.call('HGET',control,'active_fingerprint')~=ARGV[4] then return {-4,0,0,now} end
  if not active.model_enabled then
   local m={state='running',bypass=true,enqueued=now,granted=now,request_id=ARGV[11]}
   redis.call('HSET',meta,id,cjson.encode(m))
   redis.call('ZADD',running,now+cfg.lease_seconds*1000,id)
   return {2,0,0,now}
  end
 else
  local m=cjson.decode(existing)
  if m.bypass then
   if tonumber(redis.call('ZSCORE',running,id) or 0)<=now then return {-6,0,0,now} end
   return {2,0,0,now}
  end
 end
 if not active then return {-4,0,0,now} end
 cfg=active
 -- Existing work is entitled to finish under the previous generation.
else
 redis.call('SET', safetyKey, ARGV[4], 'NX')
 if redis.call('GET', safetyKey) ~= ARGV[4] then return {-4,0,0,now} end
end
-- Runtime capacity is independent of static/draining generations. Missing or
-- expired telemetry cannot raise a previously enforced pool's load.
local effective=cfg.max_running
local requirementRaw=redis.call('GET',prefix..'pressure_required')
local requirement=requirementRaw and cjson.decode(requirementRaw) or nil
if ARGV[15] and ARGV[15]~='' then
 local incoming=cjson.decode(ARGV[15])
 if not requirement or incoming.revision>requirement.revision then
  requirement=incoming;redis.call('SET',prefix..'pressure_required',ARGV[15])
 end
end
local pressureRaw=redis.call('GET',prefix..'pressure_control')
local pressure=pressureRaw and cjson.decode(pressureRaw) or nil
if requirement and requirement.guard then
 -- SQL binding survives a lost runtime key or a full Redis restore. Policy
 -- revisions never alter the model generation or force admission draining.
 local cap=requirement.fallback_running
 if pressure and pressure.guard and pressure.model_revision==(cfg.model_revision or 0) and pressure.revision==requirement.revision and pressure.epoch==requirement.epoch then
  if pressure.expires_ms>now then cap=pressure.cap else cap=math.min(cap,pressure.cap) end
  if pressure.override_until_ms and pressure.override_until_ms>0 and pressure.override_until_ms<=now then cap=math.min(cap,pressure.minimum,pressure.cap) end
 end
 effective=math.min(effective,math.max(1,cap))
elseif pressure and pressure.guard and pressure.model_revision==(cfg.model_revision or 0) then
 local cap=math.min(pressure.minimum,pressure.cap)
 if pressure.expires_ms>now then cap=pressure.cap end
 if pressure.override_until_ms and pressure.override_until_ms>0 and pressure.override_until_ms<=now then cap=math.min(cap,pressure.minimum,pressure.cap) end
 effective=math.min(effective,cap)
end
local policyRaw=redis.call('GET',prefix..'dynamic_policy')
if not policyRaw then
 redis.call('SET',prefix..'dynamic_policy',ARGV[9],'NX')
 policyRaw=redis.call('GET',prefix..'dynamic_policy')
end
local policy=cjson.decode(policyRaw)
local function evaluate(m)
 local bucket=#policy.char_limits
 for i,limit in ipairs(policy.char_limits) do if m.characters<=limit then bucket=i-1;break end end
 local initial=policy.length_scores[bucket+1]
 local fraction=math.min(math.max(0,now-m.enqueued)/(policy.compensation_seconds*1000),1)
 m.business_contribution=m.priority*policy.business_weight/10000
 m.length_contribution=(initial+(100-initial)*fraction)*policy.length_weight/10000
 m.aging_contribution=(100-initial)*fraction*policy.length_weight/10000
 m.score_numerator=m.priority*policy.business_weight*(policy.compensation_seconds*1000)+policy.length_weight*(initial*(policy.compensation_seconds*1000)+(100-initial)*math.min(math.max(0,now-m.enqueued),policy.compensation_seconds*1000))
 m.score=m.score_numerator/(10000*policy.compensation_seconds*1000)
 m.current_bucket=bucket
 m.initial_length_score=initial
 m.aging_progress=fraction
 m.policy_revision=policy.revision
 return m
end
local raw = redis.call('HGET', meta, id)
local m = raw and cjson.decode(raw) or nil
-- Count all reserved input, including stale leases until explicitly reclaimed.
-- Derive from the authoritative running set: no secondary counter can drift
-- across cancellations, upgrades, or replies lost after an atomic admission.
local budget=cfg.max_running_characters or 0
local used=0
if budget>0 then
 for _,member in ipairs(redis.call('ZRANGE',running,0,-1)) do
  local value=redis.call('HGET',meta,member)
  if not value then return {-4,0,0,now} end
  local reserved=cjson.decode(value)
  used=used+(reserved.characters or 0)
 end
 if not m and tonumber(ARGV[10])>budget then
  local rejected={priority=tonumber(ARGV[5]),bucket=tonumber(ARGV[6]),token=tonumber(ARGV[7]),user=tonumber(ARGV[8]),characters=tonumber(ARGV[10]),request_id=ARGV[11],enqueued=now}
  if ARGV[13]~='true' then emit('queue_attempted',id,rejected,'') end
  emit('queue_rejected',id,rejected,'context_capacity')
  return {-9,0,0,now}
 end
end
-- Handover probes cannot jump ahead of existing waiters or leave a source lease.
if action == 'try_enqueue' and not m and (redis.call('ZCARD',running)>=effective or redis.call('ZCARD',queue)>0 or (budget>0 and used+tonumber(ARGV[10])>budget)) then
 return {-8,0,0,now}
end
if (action == 'enqueue' or action == 'try_enqueue') and not m then
 m={priority=tonumber(ARGV[5]),bucket=tonumber(ARGV[6]),token=tonumber(ARGV[7]),user=tonumber(ARGV[8]),characters=tonumber(ARGV[10]),request_id=ARGV[11],enqueued=now}
 for i,limit in ipairs(policy.char_limits) do if m.characters<=limit then m.bucket=i-1;break end end
 if m.characters>policy.char_limits[#policy.char_limits] then m.bucket=#policy.char_limits end
 if ARGV[13]~='true' then emit('queue_attempted',id,m,'') end
 if redis.call('ZCARD', queue) >= cfg.max_waiting then emit('queue_rejected',id,m,'queue_full');return {-1,0,0,now} end
 if tonumber(redis.call('HGET', keyCounts, ARGV[7]) or 0) >= cfg.max_waiting_per_key or tonumber(redis.call('HGET', userCounts, ARGV[8]) or 0) >= cfg.max_waiting_per_user then emit('queue_rejected',id,m,'key_or_user_limit');return {-2,0,0,now} end
 local sequence=redis.call('INCR',prefix..'sequence_v2')
 m.state,m.sequence,m.deadline,m.enqueue_policy='waiting',sequence,now+cfg.max_wait_seconds*1000,policy.revision
 evaluate(m)
 m.enqueue_length_score=policy.length_scores[m.bucket+1]
 redis.call('ZADD', queue, sequence, id)
 redis.call('HINCRBY', keyCounts, ARGV[7], 1)
 redis.call('HINCRBY', userCounts, ARGV[8], 1)
 redis.call('HSET', meta, id, cjson.encode(m))
 emit('queue_enqueued',id,m,'')
end
if not m then return {-3,0,0,now} end
if m.state == 'running' then
 if tonumber(redis.call('ZSCORE', running, id) or 0) <= now then return {-6,0,0,now} end
 return {1,0,m.granted-m.enqueued,now}
end
redis.call('ZADD', expiry, math.min(m.deadline, now+cfg.lease_seconds*1000), id)
 evaluate(m)
local free=effective-redis.call('ZCARD',running)
 if free<=0 and ARGV[12]~='true' then return {0,0,math.max(0,now-m.enqueued),now} end
 local rank=0
 local precedingCharacters=0
-- Exact O(max_waiting) reference ordering. No caller-only score refresh.
for _,member in ipairs(redis.call('ZRANGE',queue,0,-1)) do
 if member~=id then
  local candidateRaw=redis.call('HGET',meta,member)
  local expires=tonumber(redis.call('ZSCORE',expiry,member) or 0)
  if candidateRaw and expires>now then
   local c=evaluate(cjson.decode(candidateRaw))
   if c.score_numerator>m.score_numerator or (c.score_numerator==m.score_numerator and (c.priority>m.priority or (c.priority==m.priority and c.sequence<m.sequence))) then rank=rank+1;precedingCharacters=precedingCharacters+c.characters end
  end
 end
end
-- Reserve space for higher-ranked waiters too, preventing shorter low-priority
-- work from continuously starving a large high-priority request.
if rank<free and (budget==0 or used+precedingCharacters+m.characters<=budget) then
 dequeue(id,m,'admitted')
 m.state,m.granted='running',now
 redis.call('HSET',meta,id,cjson.encode(m))
 redis.call('ZADD',running,now+cfg.lease_seconds*1000,id)
 emit('queue_admitted',id,m,'admitted')
 return {1,0,now-m.enqueued,now}
end
return {0,rank+1,now-m.enqueued,now}
