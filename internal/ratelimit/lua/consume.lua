-- Store 60,000 units per token. One millisecond replenishes "limit" units.
local rpm, tpm, estimate, now = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
if now == nil then
    local t = redis.call('TIME')
    now = t[1]*1000 + math.floor(t[2]/1000)
end
local state = redis.call('HMGET', KEYS[1], 'r', 't', 'ms')
local last = tonumber(state[3]) or now
now = math.max(now, last)
local elapsed = math.min(60000, now-last)
local r = math.min(rpm*60000, (tonumber(state[1]) or rpm*60000) + elapsed*rpm)
local t = math.min(tpm*60000, (tonumber(state[2]) or tpm*60000) + elapsed*tpm)
local reason, wait = '', 0
if rpm > 0 and r < 60000 then
    reason, wait = 'rpm', math.ceil((60000-r)/rpm)
end
if tpm > 0 and t < estimate*60000 then
    if reason == '' then reason = 'tpm' end
    wait = math.max(wait, math.ceil((estimate*60000-t)/tpm))
end
-- No writes on rejection, including no expiry change.
if reason == '' then
    if rpm > 0 then r = r - 60000 end
    if tpm > 0 then t = t - estimate*60000 end
    redis.call('HSET', KEYS[1], 'r', r, 't', t, 'ms', now)
    redis.call('PEXPIRE', KEYS[1], 120000)
end
return {reason, wait, math.floor(r/60000), math.floor(t/60000)}
