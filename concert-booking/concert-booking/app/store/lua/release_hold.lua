-- KEYS = sorted seat keys for the hold
-- ARGV[1] = hold_id
-- ARGV[2] = user_id (ignored if ARGV[3] == '1')
-- ARGV[3] = force ('1' or '0')
-- ARGV[4] = hold_meta_key
-- ARGV[5] = expiry_zset_key

local released = 0
for i, k in ipairs(KEYS) do
  local val = redis.call('GET', k)
  if val then
    local status, h_id, u_id = string.match(val, '^([^|]+)|([^|]+)|([^|]+)')
    if h_id == ARGV[1] then
      if ARGV[3] ~= '1' and u_id ~= ARGV[2] then
        return {0, 'HOLD_FORBIDDEN'}
      end
      if status == 'SOLD' then
        return {0, 'ALREADY_SOLD'}
      end
      if status == 'PAYING' and ARGV[3] ~= '1' then
        return {0, 'PAYMENT_IN_PROGRESS'}
      end
      redis.call('DEL', k)
      released = released + 1
    end
  end
end

redis.call('DEL', ARGV[4])
redis.call('ZREM', ARGV[5], ARGV[1])
return {1, released}
