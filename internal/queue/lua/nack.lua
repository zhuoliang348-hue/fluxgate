local task = prefix .. 'task:' .. id
if not owns(task) then return 'fenced' end
redis.call('ZREM', prefix .. 'inflight', id)
redis.call('HSET', task, 'updated_at_ms', now, 'last_error', ARGV[6], 'lease_until_ms', 0)
if ARGV[7] == '1' and canRetry(task) then
    redis.call('HSET', task, 'state', 'delayed')
    redis.call('ZADD', prefix .. 'delayed', now + tonumber(ARGV[8]), id)
    return 'retry'
end
-- Preserve diagnostics if the worker dies before persisting the terminal result.
redis.call('HSET', task, 'error_code', ARGV[9], 'status_code', ARGV[10], 'upstream', ARGV[11])
dead(task, id)
return 'dead'
