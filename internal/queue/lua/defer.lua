local task = prefix .. 'task:' .. id
if not owns(task) then return 'fenced' end
redis.call('ZREM', prefix .. 'inflight', id)
local attempt = math.max(0, tonumber(redis.call('HGET', task, 'attempt') or '1') - 1)
redis.call('HSET', task, 'attempt', attempt, 'state', 'delayed', 'lease_until_ms', 0,
    'last_error', ARGV[6], 'updated_at_ms', now)
redis.call('ZADD', prefix .. 'delayed', now + tonumber(ARGV[7]), id)
return 'deferred'
