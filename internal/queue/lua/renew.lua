local task = prefix .. 'task:' .. id
if not owns(task) then return 0 end
local expiry = now + tonumber(ARGV[6])
redis.call('HSET', task, 'updated_at_ms', now, 'lease_until_ms', expiry)
redis.call('ZADD', prefix .. 'inflight', expiry, id)
return 1
