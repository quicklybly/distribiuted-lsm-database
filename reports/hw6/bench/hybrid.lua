-- RANGE_SHARE (default 0.1) of requests are GET /v0/entities over a random 10-100% slice of all keys,
-- the rest GET /v0/entity of a random existing key. Keys are the fill.lua ones: k<thread 01..06><counter 1..PER_THREAD>, sorted by thread, then counter.
-- GET misses (404) are possible: a few fill.lua keys were never written.
local THREADS = 6
local PER_THREAD = tonumber(os.getenv("PER_THREAD") or "166609")
local RANGE_SHARE = tonumber(os.getenv("RANGE_SHARE") or "0.1")
local TOTAL = THREADS * PER_THREAD
local threads = {}

function setup(thread)
    table.insert(threads, thread)
    thread:set("thread_id", #threads)
end

function init(args)
    math.randomseed(os.time() + (thread_id or 0) * 7919)
    for _ = 1, 10 do math.random() end
end

local function key(index)
    return string.format("k%02d%08d", math.floor(index / PER_THREAD) + 1, index % PER_THREAD + 1)
end

function request()
    if math.random() >= RANGE_SHARE then
        return wrk.format("GET", "/v0/entity?id=" .. key(math.random(0, TOTAL - 1)))
    end
    local count = math.floor(TOTAL * (0.1 + 0.9 * math.random()))
    local from = math.random(0, TOTAL - count)
    local path = "/v0/entities?start=" .. key(from)
    if from + count < TOTAL then
        path = path .. "&end=" .. key(from + count)
    end
    return wrk.format("GET", path)
end

-- 5xx counter only for the GET-only run: defining response() makes wrk2 buffer bodies, a range would be 4 GB
if RANGE_SHARE == 0 then
    errors_5xx = 0

    function response(status, headers, body)
        if status >= 500 then
            errors_5xx = errors_5xx + 1
        end
    end

    function done(summary, latency, requests)
        local total = 0
        for _, thread in ipairs(threads) do
            total = total + (thread:get("errors_5xx") or 0)
        end
        io.write(string.format("5xx responses: %d\n", total))
    end
end
