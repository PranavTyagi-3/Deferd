-- Insert a job hash unless it exists, and index it.
--
-- KEYS[1]  job key
-- KEYS[2]  finished sorted set
-- KEYS[3]  owners set
-- ARGV[1]  job id
-- ARGV[2]  owner key prefix
-- ARGV[3]  score (purge_at in microseconds, or '' for a final job that is never purged)
-- ARGV[4..] field/value pairs of the job hash (version, state, final, owner_member,
--           owner_incarnation, data)
--
-- Returns 1 if inserted, 0 if the job already existed.

if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
local fields = {}
local f = {}
for i = 4, #ARGV do
  fields[#fields + 1] = ARGV[i]
  if (i - 4) % 2 == 0 then
    f[ARGV[i]] = ARGV[i + 1]
  end
end
redis.call('HSET', KEYS[1], unpack(fields))
if f['final'] == '1' then
  if ARGV[3] ~= '' then
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
  end
elseif f['owner_member'] ~= '' then
  local label = f['owner_member'] .. ':' .. f['owner_incarnation']
  redis.call('SADD', ARGV[2] .. label, ARGV[1])
  redis.call('SADD', KEYS[3], label)
end
return 1
