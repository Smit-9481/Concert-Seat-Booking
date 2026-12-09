-- KEYS = sorted seat keys for the hold
-- ARGV[1] = hold_id
-- ARGV[2] = user_id
-- ARGV[3] = grace_ttl_ms
-- ARGV[4] = new_expires_at_ms
-- ARGV[5] = hold_meta_key
-- ARGV[6] = updated_hold_meta_json
-- ARGV[7] = expiry_zset_key

for i, k in ipairs(KEYS) do
  local val = redis.call('GET', k)
  if not val then
    return {0, 'HOLD_EXPIRED'}
  end
  local status, h_id, u_id = string.match(val, '^([^|]+)|([^|]+)|([^|]+)')
  if h_id ~= ARGV[1] then
    return {0, 'HOLD_CONFLICT'}
  end
  if u_id ~= ARGV[2] then
    return {0, 'HOLD_FORBIDDEN'}
  end
  if status ~= 'HELD' then
    return {0, 'INVALID_STATE_' .. tostring(status)}
  end
end

local new_payload = 'PAYING|' .. ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[4]
for i, k in ipairs(KEYS) do
  redis.call('SET', k, new_payload, 'PX', ARGV[3])
end

redis.call('SET', ARGV[5], ARGV[6], 'PX', ARGV[3] + 60000)
redis.call('ZADD', ARGV[7], ARGV[4], ARGV[1])
return {1, ARGV[1]}
