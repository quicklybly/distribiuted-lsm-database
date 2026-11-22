package.path = debug.getinfo(1, "S").source:match("^@?(.*[/\\])") .. "?.lua;" .. package.path
local common = require("common")
common.track_5xx()

local MAX_BODY = 256
local pool

local query

function init(args)
    query = common.replication_query()
    common.seed((thread_id or 0) * 7919)
    pool = common.make_pool(64 * 1024)
end

function request()
    local len = math.random(1, MAX_BODY)
    local offset = math.random(1, #pool - len + 1)
    local body = pool:sub(offset, offset + len - 1)
    return wrk.format("PUT", "/v0/entity?id=" .. common.random_key() .. query, nil, body)
end
