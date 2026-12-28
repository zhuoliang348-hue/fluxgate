-- Every operation uses one clock sample and the same fencing rules.
local prefix, now, id = ARGV[1], tonumber(ARGV[2]), ARGV[3]
if not now then
    local t = redis.call('TIME')
    now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function ready(task, key)
    redis.call('RPUSH', prefix .. 'ready:' .. redis.call('HGET', task, 'priority'), key)
end

local function nextToken()
    redis.call('INCR', prefix .. 'seq')
    -- Keep the decimal string intact even above Lua's exact integer range.
    return redis.call('GET', prefix .. 'seq')
end

local function owns(task)
    local fields = redis.call('HMGET', task, 'state', 'worker_id', 'lease_token', 'lease_until_ms')
    return fields[1] == 'running' and fields[2] == ARGV[4] and fields[3] == ARGV[5]
        and tonumber(fields[4]) > now
end

local function canRetry(task)
    return tonumber(redis.call('HGET', task, 'attempt')) < tonumber(redis.call('HGET', task, 'max_retries'))
end

local function dead(task, key)
    redis.call('HSET', task, 'state', 'dead', 'dead_at_ms', now)
    redis.call('RPUSH', prefix .. 'dlq', key)
end
