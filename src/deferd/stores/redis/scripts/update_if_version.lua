-- Atomic compare-and-set on a job hash.
--
-- KEYS[1]  job key
-- KEYS[2]  finished sorted set
-- KEYS[3]  owners set
-- ARGV[1]  expected version
-- ARGV[2]  expected owner incarnation
-- ARGV[3]  job id
-- ARGV[4]  owner key prefix
-- ARGV[5]  score (purge_at in microseconds, or '' for a final job that is never purged)
-- ARGV[6..] field/value pairs to set (version, state, final, owner_member,
--           owner_incarnation, data)
--
-- Returns 1 if applied, 0 if version or owner didn't match or the job is in a final state.

local old = redis.call('HMGET', KEYS[1], 'version', 'owner_incarnation', 'final', 'owner_member')
if not old[1] or old[1] ~= ARGV[1] or old[2] ~= ARGV[2] or old[3] == '1' then
  return 0
end

local fields = {}
local f = {}
for i = 6, #ARGV do
  fields[#fields + 1] = ARGV[i]
  if (i - 6) % 2 == 0 then
    f[ARGV[i]] = ARGV[i + 1]
  end
end
redis.call('HSET', KEYS[1], unpack(fields))

-- Take the job out of the old owner's set.
local old_label = old[4] .. ':' .. old[2]
if old[4] ~= '' then
  local old_set = ARGV[4] .. old_label
  redis.call('SREM', old_set, ARGV[3])
  if redis.call('SCARD', old_set) == 0 then
    redis.call('SREM', KEYS[3], old_label)
  end
end

-- A final job goes to the finished set; any other job goes to its owner's set.
if f['final'] == '1' then
  if ARGV[5] ~= '' then
    redis.call('ZADD', KEYS[2], ARGV[5], ARGV[3])
  end
elseif f['owner_member'] ~= '' then
  local label = f['owner_member'] .. ':' .. f['owner_incarnation']
  redis.call('SADD', ARGV[4] .. label, ARGV[3])
  redis.call('SADD', KEYS[3], label)
end
return 1
