-- Sequential keys k<thread><counter>, VALUE_SIZE bytes each: every PUT is a new key, no overwrites
local VALUE_SIZE = tonumber(os.getenv("VALUE_SIZE") or "4000")
local alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
local threads = {}
local pool
local counter = 0

function setup(thread)
    table.insert(threads, thread)
    thread:set("thread_id", #threads)
end

function init(args)
    math.randomseed(os.time() + (thread_id or 0) * 7919)
    local chars = {}
    for i = 1, 64 * 1024 do
        local idx = math.random(1, #alphabet)
        chars[i] = alphabet:sub(idx, idx)
    end
    pool = table.concat(chars)
end

function request()
    counter = counter + 1
    local offset = math.random(1, #pool - VALUE_SIZE + 1)
    local key = string.format("k%02d%08d", thread_id, counter)
    return wrk.format("PUT", "/v0/entity?id=" .. key, nil, pool:sub(offset, offset + VALUE_SIZE - 1))
end
