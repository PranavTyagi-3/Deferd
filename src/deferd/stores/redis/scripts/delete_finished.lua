-- Delete old final jobs.
--
-- KEYS[1]  finished sorted set
-- ARGV[1]  job key prefix
-- ARGV[2]  cutoff score (purge_at in microseconds); jobs strictly before it are deleted
-- ARGV[3]  limit
--
-- Returns how many jobs were deleted.

local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. ARGV[2], 'LIMIT', 0, ARGV[3])
for _, id in ipairs(ids) do
  redis.call('DEL', ARGV[1] .. id)
  redis.call('ZREM', KEYS[1], id)
end
return #ids
