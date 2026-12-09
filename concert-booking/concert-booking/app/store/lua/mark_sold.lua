-- KEYS = sorted seat keys for the hold
-- ARGV[1] = hold_id
-- ARGV[2] = booking_id
-- ARGV[3] = hold_meta_key
-- ARGV[4] = expiry_zset_key
-- ARGV[5] = sold_set_key ({show42}:sold_seats)

for i, k in ipairs(KEYS) do
  local val = redis.call('GET', k)
  if not val then
    return {0, 'HOLD_EXPIRED'}
  end
  local status, h_id, u_id = string.match(val, '^([^|]+)|([^|]+)|([^|]+)')
  if h_id ~= ARGV[1] then
    return {0, 'HOLD_MISMATCH'}
  end
  if status ~= 'PAYING' and status ~= 'SOLD' then
    return {0, 'INVALID_STATE_' .. tostring(status)}
  end
end

for i, k in ipairs(KEYS) do
  local val = redis.call('GET', k)
  local _, _, u_id = string.match(val, '^([^|]+)|([^|]+)|([^|]+)')
  local sold_payload = 'SOLD|' .. ARGV[2] .. '|' .. tostring(u_id) .. '|0'
  redis.call('SET', k, sold_payload)
  redis.call('PERSIST', k)
  local seat_id = string.match(k, ':seat:(.+)$')
  if seat_id then
    redis.call('SADD', ARGV[5], seat_id)
  end
end

redis.call('DEL', ARGV[3])
redis.call('ZREM', ARGV[4], ARGV[1])
return {1, ARGV[2]}
