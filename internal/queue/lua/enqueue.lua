local task = prefix .. 'task:' .. id
if ARGV[4] == 'replay' then
    if redis.call('HGET', task, 'state') ~= 'dead' then return 0 end
    redis.call('LREM', prefix .. 'dlq', 0, id)
    redis.call('HINCRBY', task, 'generation', 1)
    redis.call('HDEL', task, 'error_code', 'status_code', 'upstream')
    redis.call('HSET', task, 'state', 'queued', 'attempt', 0, 'worker_id', '',
        'dead_at_ms', 0, 'last_error', '', 'updated_at_ms', now)
    ready(task, id)
    return 1
end
if redis.call('EXISTS', task) == 1 then return 1 end
local delay = tonumber(ARGV[8])
redis.call('HSET', task, 'id', id, 'payload', ARGV[5], 'priority', ARGV[6],
    'max_retries', ARGV[7], 'state', delay > 0 and 'delayed' or 'queued',
    'attempt', 0, 'worker_id', '', 'lease_token', 0, 'lease_until_ms', 0,
    'reclaim_count', 0, 'last_error', '', 'created_at_ms', now, 'updated_at_ms', now,
    'dead_at_ms', 0, 'generation', 0)
if delay > 0 then
    redis.call('ZADD', prefix .. 'delayed', now + delay, id)
else
    ready(task, id)
end
return 0
