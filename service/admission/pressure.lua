-- Independent runtime capacity protocol. All timestamps/leases use Redis TIME.
local prefix,action=KEYS[1],ARGV[1]
local key=prefix..'pressure_control'
local t=redis.call('TIME');local now=t[1]*1000+math.floor(t[2]/1000)
local raw=redis.call('GET',key)
local s=raw and cjson.decode(raw) or nil
if action=='read' then return raw or '' end
local cfg=cjson.decode(ARGV[2])
local activeRaw=redis.call('HGET',prefix..'model_control','active')
local desiredRaw=redis.call('HGET',prefix..'model_control','desired')
if not activeRaw or activeRaw~=desiredRaw then return redis.error_reply('model is draining') end
local active=cjson.decode(activeRaw)
if not active.model_enabled or active.model_revision~=cfg.model_revision or active.max_running~=cfg.max_running then return redis.error_reply('model revision is inactive') end
if action=='configure' then
 local row=cjson.decode(ARGV[3]);local p=cjson.decode(row.config)
 if p.model_revision~=cfg.model_revision then return redis.error_reply('policy model revision mismatch') end
 if s and s.revision>row.revision then return redis.error_reply('stale pressure policy') end
 if s and s.revision==row.revision then
  if s.epoch~=row.epoch then return redis.error_reply('pressure epoch mismatch') end
  return cjson.encode(s)
 end
 local cap=p.initial_running
 local minimum=row.fallback_running or p.min_running
 -- Disabling/observing a previously enforced policy holds a safe cap. Only an
 -- explicit, audited override can restore static capacity. No delete-to-bypass.
 local guarded=s and s.guard and s.model_revision==cfg.model_revision
 if guarded then cap=math.min(cap,s.expires_ms>now and s.cap or s.minimum)
 elseif row.guard then cap=minimum end
 s={revision=row.revision,epoch=row.epoch,model_revision=cfg.model_revision,mode=p.mode,
 minimum=minimum,cap=math.max(1,cap),guard=row.guard or p.mode=='enforce' or guarded or false,
 expires_ms=now+p.runtime_ttl_seconds*1000,ttl_ms=p.runtime_ttl_seconds*1000,fence=(s and s.fence or 0)+1,
 owner='',lease_until=0,last_change_ms=now,healthy_since_ms=0,evidence=0,evidence_at_ms=0,overload_evidence_ms=0,unhealthy_windows=0,state='unknown',last_decision=ARGV[4],override_until_ms=0}
 if row.guard then redis.call('SET',prefix..'pressure_required',ARGV[3]) end
 redis.call('SET',key,cjson.encode(s));return cjson.encode(s)
end
if not s or s.revision~=tonumber(ARGV[3]) or s.epoch~=ARGV[4] or s.model_revision~=cfg.model_revision then return redis.error_reply('stale pressure generation') end
if action=='lease' or action=='manual_lease' then
 local owner=ARGV[5]
 if action~='manual_lease' and s.lease_until>now and s.owner~=owner then return '' end
 if s.lease_until<=now or s.owner~=owner then s.fence=s.fence+1 end
 s.owner=owner;s.lease_until=now+10000
 redis.call('SET',key,cjson.encode(s));return cjson.encode(s)
end
if action=='checkpoint' then
 local d=cjson.decode(ARGV[5])
 if s.fence~=d.fence or s.owner~=d.owner or s.lease_until<=now or s.last_decision~=d.previous then return redis.error_reply('stale pressure writer') end
 if d.manual_override then
  if s.override_until_ms<=now then return redis.error_reply('manual override expired') end
 elseif s.cap>s.minimum and (s.expires_ms<=now or (s.override_until_ms>0 and s.override_until_ms<=now)) then
  return redis.error_reply('pressure runtime expired')
 end
 if d.telemetry_fresh~=false then s.expires_ms=now+s.ttl_ms end
 s.state=d.state;s.evidence=d.evidence;s.evidence_at_ms=d.evidence_at_ms
 s.healthy_since_ms=d.healthy_since_ms;s.unhealthy_windows=d.unhealthy_windows;s.overload_evidence_ms=d.overload_evidence_ms or 0
 if s.override_until_ms>0 and s.override_until_ms<=now then s.override_until_ms=0 end
 redis.call('SET',key,cjson.encode(s));return cjson.encode(s)
end
if action=='apply' then
 local d=cjson.decode(ARGV[5])
 if s.last_decision==d.id then return cjson.encode(s) end
 if s.fence~=d.fence or s.owner~=d.owner or s.lease_until<=now or s.last_decision~=d.previous then return redis.error_reply('stale pressure writer') end
 if d.cap<1 or d.cap>cfg.max_running then return redis.error_reply('invalid runtime cap') end
 if d.cap<s.minimum then return redis.error_reply('cap below fallback') end
 if d.kind~='override' and s.mode~='enforce' and d.cap>s.cap then return redis.error_reply('observation cannot change capacity') end
 if d.kind~='override' and s.override_until_ms>now and d.cap~=s.cap then return redis.error_reply('manual override active') end
 if d.cap~=s.cap then s.last_change_ms=now end
 s.cap=d.cap;s.last_decision=d.id
 if d.telemetry_fresh~=false or d.kind=='override' then s.expires_ms=now+s.ttl_ms end
 s.state=d.state;s.evidence=d.evidence;s.evidence_at_ms=d.evidence_at_ms;s.healthy_since_ms=d.healthy_since_ms;s.unhealthy_windows=d.unhealthy_windows;s.overload_evidence_ms=d.overload_evidence_ms or 0
 if s.override_until_ms>0 and s.override_until_ms<=now then s.override_until_ms=0 end
 if d.kind=='override' then s.guard=true;s.override_until_ms=now+d.duration_seconds*1000 end
 redis.call('SET',key,cjson.encode(s));return cjson.encode(s)
end
return redis.error_reply('invalid pressure action')
