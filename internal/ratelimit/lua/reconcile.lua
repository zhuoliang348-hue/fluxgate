local rpm, tpm, delta, now = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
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
t = math.max(0, math.min(tpm*60000, t + delta*60000))
redis.call('HSET', KEYS[1], 'r', r, 't', t, 'ms', now)
redis.call('PEXPIRE', KEYS[1], 120000)
return math.floor(t/60000)
