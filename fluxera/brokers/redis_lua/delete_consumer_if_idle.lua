-- Delete a consumer only while it owns no pending entries. XGROUP DELCONSUMER
-- drops the consumer's PEL rows, after which nobody can reclaim those entries.
-- A consumer whose settlement failed still owns them; keep it so another
-- consumer reclaims them once their lease expires.
local pending = redis.pcall('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2])
if type(pending) == 'table' and pending.err then
    return 0  -- No stream or group: there is no consumer to delete.
end
if #pending > 0 then
    return 0
end
redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
return 1
