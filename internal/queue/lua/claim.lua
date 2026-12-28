for _, list in ipairs(KEYS) do
    local key = redis.call('LPOP', list)
    if key then
        local task = prefix .. 'task:' .. key
        local expiry = now + tonumber(ARGV[5])
        redis.call('HINCRBY', task, 'attempt', 1)
        redis.call('HSET', task, 'state', 'running', 'worker_id', ARGV[4],
            'lease_token', nextToken(), 'lease_until_ms', expiry, 'updated_at_ms', now)
        redis.call('ZADD', prefix .. 'inflight', expiry, key)
        return redis.call('HGETALL', task)
    end
end
return {}
