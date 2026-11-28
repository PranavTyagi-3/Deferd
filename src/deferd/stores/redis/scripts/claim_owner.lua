-- Atomically move non-final jobs from dead owners to a new owner.
--
-- KEYS[1]  owners set
-- ARGV[1]  owner key prefix
-- ARGV[2]  job key prefix
-- ARGV[3]  new member
-- ARGV[4]  new incarnation
-- ARGV[5]  limit
-- ARGV[6]  number of owners to claim from (n)
-- ARGV[7]  number of job ids to restrict to (m), or -1 for no restriction
-- ARGV[8 .. 7+n]      owners to claim from, as "member:incarnation"
-- ARGV[8+n .. 7+n+m]  job ids to restrict to
--
-- Re-checks the owner of each job, increments version, returns the claimed IDs.

local limit = tonumber(ARGV[5])
local n = tonumber(ARGV[6])
local m = tonumber(ARGV[7])
local new_label = ARGV[3] .. ':' .. ARGV[4]
local claimed = {}
local from = {}
for i = 1, n do
  from[ARGV[7 + i]] = true
end

-- Move one job to the new owner, if its current owner is one we claim from.
local function take(id)
  local job_key = ARGV[2] .. id
  local cur = redis.call('HMGET', job_key, 'owner_member', 'owner_incarnation', 'final')
  if not cur[1] or cur[3] == '1' or cur[1] == '' then
    return
  end
  local label = cur[1] .. ':' .. cur[2]
  if not from[label] then
    return
  end
  local old_set = ARGV[1] .. label
  redis.call('SREM', old_set, id)
  if redis.call('SCARD', old_set) == 0 then
    redis.call('SREM', KEYS[1], label)
  end
  redis.call('SADD', ARGV[1] .. new_label, id)
  redis.call('SADD', KEYS[1], new_label)
  redis.call('HSET', job_key, 'owner_member', ARGV[3], 'owner_incarnation', ARGV[4])
  redis.call('HINCRBY', job_key, 'version', 1)
  claimed[#claimed + 1] = id
end

if m >= 0 then
  for i = 1, m do
    if #claimed >= limit then break end
    take(ARGV[7 + n + i])
  end
else
  for label, _ in pairs(from) do
    local want = limit - #claimed
    if want <= 0 then break end
    for _, id in ipairs(redis.call('SRANDMEMBER', ARGV[1] .. label, want)) do
      take(id)
    end
  end
end
return claimed
