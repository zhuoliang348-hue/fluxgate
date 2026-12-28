local task = prefix .. 'task:' .. id
if not owns(task) then return 0 end
redis.call('ZREM', prefix .. 'inflight', id)
redis.call('HSET', task, 'state', 'completed', 'updated_at_ms', now, 'lease_until_ms', 0)
redis.call('PEXPIRE', task, ARGV[6])
return 1
