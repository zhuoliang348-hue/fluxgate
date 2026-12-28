local delayed = prefix .. 'delayed'
local due = redis.call('ZRANGEBYSCORE', delayed, '-inf', now, 'LIMIT', 0, ARGV[4])
for _, key in ipairs(due) do
    local task = prefix .. 'task:' .. key
    redis.call('ZREM', delayed, key)
    redis.call('HSET', task, 'state', 'queued', 'updated_at_ms', now)
    ready(task, key)
end
return #due
