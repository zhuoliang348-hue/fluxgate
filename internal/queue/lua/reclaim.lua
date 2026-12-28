local inflight = prefix .. 'inflight'
local expired = redis.call('ZRANGEBYSCORE', inflight, '-inf', now, 'LIMIT', 0, ARGV[4])
local delay = tonumber(ARGV[5])
for _, key in ipairs(expired) do
    local task = prefix .. 'task:' .. key
    redis.call('ZREM', inflight, key)
    redis.call('HINCRBY', task, 'reclaim_count', 1)
    redis.call('HSET', task, 'lease_token', nextToken(), 'worker_id', '', 'lease_until_ms', 0,
        'updated_at_ms', now, 'last_error', 'lease expired')
    if not canRetry(task) then
        dead(task, key)
    elseif delay > 0 then
        redis.call('HSET', task, 'state', 'delayed')
        redis.call('ZADD', prefix .. 'delayed', now + delay, key)
    else
        redis.call('HSET', task, 'state', 'queued')
        ready(task, key)
    end
end
return expired
