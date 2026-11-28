-- Atomically register an application as the user of an app_name.
--
-- KEYS[1]  the app hash
-- ARGV[1]  fingerprint
-- ARGV[2]  description
-- ARGV[3]  now, in microseconds
-- ARGV[4]  "1" to take over a record with another fingerprint
-- ARGV[5]  stale_after, in microseconds
--
-- Returns {fingerprint, description, first_seen, last_seen, replaced}; replaced is the old
-- fingerprint when this call replaced a record, else "".

local cur = redis.call('HMGET', KEYS[1], 'fingerprint', 'description', 'first_seen', 'last_seen')
local now = tonumber(ARGV[3])

local function create(replaced)
  redis.call('HSET', KEYS[1], 'fingerprint', ARGV[1], 'description', ARGV[2],
             'first_seen', ARGV[3], 'last_seen', ARGV[3])
  return {ARGV[1], ARGV[2], ARGV[3], ARGV[3], replaced}
end

if not cur[1] then
  return create('')
end
if cur[1] == ARGV[1] then
  redis.call('HSET', KEYS[1], 'last_seen', ARGV[3])
  return {cur[1], cur[2], cur[3], ARGV[3], ''}
end
if ARGV[4] == '1' or tonumber(cur[4]) < now - tonumber(ARGV[5]) then
  return create(cur[1])
end
return {cur[1], cur[2], cur[3], cur[4], ''}
