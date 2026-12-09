-- KEYS = sorted seat keys for the show: {show42}:seat:R001-S001, ...
-- ARGV[1] = hold_id
-- ARGV[2] = user_id
-- ARGV[3] = ttl_ms
-- ARGV[4] = expires_at_ms
-- ARGV[5] = hold_meta_key ({show42}:hold:<hold_id>)
-- ARGV[6] = hold_meta_json
-- ARGV[7] = expiry_zset_key ({show42}:hold_expiries)

for i, k in ipairs(KEYS) do
  if redis.call('EXISTS', k) == 1 then
    return {0, k}
  end
end

local payload = 'HELD|' .. ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[4]
for i, k in ipairs(KEYS) do
  redis.call('SET', k, payload, 'PX', ARGV[3])
end

redis.call('SET', ARGV[5], ARGV[6], 'PX', ARGV[3] + 60000)
redis.call('ZADD', ARGV[7], ARGV[4], ARGV[1])
return {1, ARGV[1]}
