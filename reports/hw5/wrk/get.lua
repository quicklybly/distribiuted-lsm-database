package.path = debug.getinfo(1, "S").source:match("^@?(.*[/\\])") .. "?.lua;" .. package.path
local common = require("common")
common.track_5xx()

local query

function init(args)
    query = common.replication_query()
    common.seed((thread_id or 0) * 7919)
end

function request()
    return wrk.format("GET", "/v0/entity?id=" .. common.random_key() .. query)
end
