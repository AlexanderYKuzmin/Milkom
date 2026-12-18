-- Хост-тест логики flow_calc.lua (мок SimpLight API, Lua 5.1)
package.path = "/workspace/scripts/?.lua;" .. package.path

-- ==== Мок SimpLight 5.0 runtime ====
local coroutines = {}
_G.async = function(fn)
  local co = coroutine.create(fn)
  local obj
  obj = {
    catch = function(self, h) obj._catch = h; return obj end,
    finally = function(self, h) obj._finally = h; return obj end,
  }
  coroutines[#coroutines+1] = { co = co, obj = obj }
  return obj
end
_G.await = function(x) return x end   -- моки синхронные

local written = {}
package.loaded["simplight.api.channels"] = {
  readMany = function(names)
    local res = {}
    for i, nm in ipairs(names) do
      res[i] = { name = nm, value = _G.liveValues and _G.liveValues[nm] }
    end
    return res
  end,
  writeMany = function(opts)
    for _, v in ipairs(opts.values) do written[v.name] = v.value end
    return true
  end,
}

local BASE = 1000000
package.loaded["moments"] = {
  getLastRaw = function(opts)
    local hist = _G.history and _G.history[opts.channelName]
    if hist == nil then error("no history api") end
    local best
    for _, rec in ipairs(hist) do
      if rec.timestamp <= opts.ending and (not best or rec.timestamp >= best.timestamp) then
        best = rec
      end
    end
    return best
  end,
}

package.loaded["logger"] = {
  info = function() end, infoF = function() end,
  warn = function(t, m) print("[WARN]", tostring(m or t)) end,
  warnF = function(tag, fmt, ...) print("[WARN]", string.format(fmt, ...)) end,
  error = function() end, errorF = function() end,
  debug = function() end, debugF = function() end,
}
package.loaded["async"] = _G.async

local T = BASE
_G.time = { now = function() return T end }
_G.setInterval = function() return 1 end
_G.clearInterval = function() end
_G.setTimeout = function() end

local fc = require("flow_calc")

local function resumeAll()
  for _, c in ipairs(coroutines) do
    local ok, err = coroutine.resume(c.co)
    if not ok then
      print("[COROUTINE ERROR]", tostring(err))
      if c.obj._catch then c.obj._catch(err) end
    end
  end
  coroutines = {}
end

local V1 = "Тв_цех.FM-1.Reg_R.SCo_Объем"
local m1
for _, m in ipairs(fc._meters) do if m.n == 1 then m1 = m end end
assert(m1, "meter 1 found")
assert(#fc._meters == 22, "22 meters, got " .. #fc._meters)

local fails = 0
local function check(name, cond)
  if cond then print("PASS:", name) else print("FAIL:", name); fails = fails + 1 end
end

-- 1) Первая точка -> WARMUP, Flow=0
history = { [V1] = { { value = 100.0, timestamp = BASE } } }
T = BASE
fc._tickOnce(); resumeAll()
check("warmup on first point", m1.status == "WARMUP" and written["1_Расход"] == 0)

-- 2) Ровно через 60 с: dV=0.5 -> 30 м3/ч, OK
history = { [V1] = {
  { value = 100.0, timestamp = BASE },
  { value = 100.5, timestamp = BASE + 60000 },
} }
T = BASE + 60000
fc._tickOnce(); resumeAll()
check("OK after window filled", m1.status == "OK")
check("flow = 30 m3/h", math.abs(written["1_Расход"] - 30) < 1e-9)

-- 3) Простой: V не растёт -> Flow 0, OK
history = { [V1] = {
  { value = 100.5, timestamp = BASE + 60000 },
  { value = 100.5, timestamp = BASE + 120000 },
} }
T = BASE + 120000
fc._tickOnce(); resumeAll()
check("idle -> flow 0, OK", written["1_Расход"] == 0 and m1.status == "OK")

-- 4) Сброс счётчика: V_now < V_old -> окно сброшено (1 точка), WARMUP
history = { [V1] = {
  { value = 100.5, timestamp = BASE + 120000 },
  { value = 3.0,   timestamp = BASE + 123000 },
} }
T = BASE + 123000
fc._tickOnce(); resumeAll()
check("counter drop -> window reset (1 point)", m1.count == 1)
check("after reset -> WARMUP, flow 0", m1.status == "WARMUP" and written["1_Расход"] == 0)

-- 5) Накопление заново: через 60 с от новой точки -> OK, 0.1 м3/60с = 6 м3/ч
history = { [V1] = {
  { value = 3.0, timestamp = BASE + 123000 },
  { value = 3.1, timestamp = BASE + 183000 },
} }
T = BASE + 183000
fc._tickOnce(); resumeAll()
check("reaccumulated -> OK", m1.status == "OK")
check("flow = 6 m3/h", math.abs(written["1_Расход"] - 6) < 1e-9)

-- 6) Скользящее окно: старые точки вытесняются, dt окна = 60 с
history = { [V1] = {
  { value = 3.1, timestamp = BASE + 183000 },
  { value = 3.2, timestamp = BASE + 243000 },
} }
T = BASE + 243000
fc._tickOnce(); resumeAll()
check("sliding window -> OK", m1.status == "OK")
check("flow = 60*0.1/60*... = 6 m3/h", math.abs(written["1_Расход"] - 6) < 1e-9)

-- 7) История недоступна -> фолбэк live-readMany
history = nil
liveValues = { [V1] = 10.0 }
fc._resetWindow(m1)
T = BASE + 300000
fc._tickOnce(); resumeAll()
check("fallback live -> WARMUP first", m1.status == "WARMUP")
liveValues = { [V1] = 10.25 }
T = BASE + 360000
fc._tickOnce(); resumeAll()
check("fallback live -> 0.25/60s = 15 m3/h, OK", m1.status == "OK" and math.abs(written["1_Расход"] - 15) < 1e-9)

print(fails == 0 and "ALL TESTS PASSED" or (fails .. " TESTS FAILED"))
os.exit(fails == 0 and 0 or 1)
