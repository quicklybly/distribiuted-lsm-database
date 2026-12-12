local M = {}

M.keyspace = tonumber(os.getenv("KEYSPACE") or "1000000")
-- KEY_PREFIX: prepended to every key, e.g. to tell the writes of one phase apart
M.key_prefix = os.getenv("KEY_PREFIX") or ""

local alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

function M.seed(salt)
    math.randomseed(os.time() + math.floor(os.clock() * 1000000) + (salt or 0))
    for _ = 1, 10 do math.random() end
end

-- Pool of random chars
function M.make_pool(size)
    local chars = {}
    for i = 1, size do
        local idx = math.random(1, #alphabet)
        chars[i] = alphabet:sub(idx, idx)
    end
    return table.concat(chars)
end

-- ACK / FROM: replication query parameters appended to every request, unset = server default
function M.replication_query()
    local query = ""
    local ack, from = os.getenv("ACK") or "", os.getenv("FROM") or ""
    if ack ~= "" then query = query .. "&ack=" .. ack end
    if from ~= "" then query = query .. "&from=" .. from end
    return query
end

function M.random_key()
    return M.key_prefix .. "k" .. math.random(0, M.keyspace - 1)
end

-- NODES="node1:8080,node2:8080": wrk2 threads are assigned to the nodes round-robin.
-- Resolved once, in the main state, where setup() runs.
local nodes
local function node_addrs()
    if nodes == nil then
        nodes = {}
        for host, port in (os.getenv("NODES") or ""):gmatch("([^,:]+):(%d+)") do
            table.insert(nodes, wrk.lookup(host, port)[1])
        end
    end
    return nodes
end

-- Counts 5xx responses (non-2xx alone is useless for GET: misses are 404)
-- and prints the total as "5xx responses: N" after the wrk2 report.
function M.track_5xx()
    local threads = {}
    errors_5xx = 0 -- global: read from worker thread states via thread:get()

    function setup(thread)
        table.insert(threads, thread)
        -- distinct random seed per wrk2 thread (threads start at the same moment)
        thread:set("thread_id", #threads)
        local addrs = node_addrs()
        if #addrs > 0 then
            thread.addr = addrs[(#threads - 1) % #addrs + 1]
        end
    end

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

return M
