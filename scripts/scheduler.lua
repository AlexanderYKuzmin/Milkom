-- scheduler.lua
-- Планировщик последовательных шагов.
-- ВАЖНО: внутри цикла НЕ вызывать setInterval/clearInterval —
-- вложенные таймеры сбивают основной repeating setInterval в SimpLight.
--
-- Каждый вызов start() — независимое состояние, можно запускать
-- несколько планировщиков параллельно.
--
-- opts:
--   pollMs          number   период тика, мс (по умолчанию 30000)
--   logName         string   имя логгера (по умолчанию "scheduler")
--   runImmediately  boolean  выполнить первый тик сразу (по умолчанию false)
--   startOffsetMs   number   задержка перед первым тиком, мс (по умолчанию 0)
--   slowStepMs      number   порог "медленного" шага, мс (по умолчанию 2000; nil — не логировать)

local async   = require("async")
local promise = require("promise")
local log     = require("log")

local M = {}

local DEFAULT_POLL_MS   = 30000
local DEFAULT_SLOW_STEP = 2000

--- Выполняет один шаг. Ошибка шага не роняет весь цикл.
local function runStep(logName, slowStepMs, step, index, total, setLabel)
  local label = step.name or ("step_" .. tostring(index))
  setLabel(label)

  return promise:new(function(resolve)
    local t0 = os.clock()

    async(function()
      if step.runOnce then
        local p = step.runOnce()
        if p ~= nil then
          await(p)
        end
      end
    end)
    :catch(function(err)
      log.alarmF(logName, "шаг ALARM %d/%d %s: %s",
        index, total, label, tostring(err))
    end)
    :finally(function()
      local dtMs = math.floor((os.clock() - t0) * 1000)
      if slowStepMs and dtMs >= slowStepMs then
        log.warnF(logName, "шаг SLOW %d/%d %s dt=%d мс",
          index, total, label, dtMs)
      end
      setLabel("-")
      resolve()
    end)
  end)
end

--- @param steps table[] { name = string, runOnce = function }
--- @param opts  table|nil
function M.start(steps, opts)
  opts = opts or {}
  local pollMs        = opts.pollMs        or DEFAULT_POLL_MS
  local logName       = opts.logName       or "scheduler"
  local slowStepMs    = opts.slowStepMs
  if slowStepMs == nil then slowStepMs = DEFAULT_SLOW_STEP end
  local total         = #steps

  local inProgress       = false
  local cycleCount       = 0
  local skipCount        = 0
  local currentStepLabel = "-"

  local function setLabel(l) currentStepLabel = l end

  -- Стартовый лог: одна строка + перечень шагов
  log.infoF(logName,
    "START: шагов=%d, POLL_MS=%d, offset=%d мс",
    total, pollMs, opts.startOffsetMs or 0)

  local names = {}
  for i, step in ipairs(steps) do
    names[#names + 1] = string.format("%d) %s", i, tostring(step.name or ("step_" .. i)))
  end
  log.info(logName, "шаги: " .. table.concat(names, "; "))

  local function onTick()
    if inProgress then
      skipCount = skipCount + 1
      log.warnF(logName,
        "SKIP tick: предыдущий цикл ещё идёт (skips=%d, step=%s)",
        skipCount, tostring(currentStepLabel))
      return
    end

    inProgress = true
    cycleCount = cycleCount + 1
    local cycleNo = cycleCount
    local t0      = os.clock()

    async(function()
      for i, step in ipairs(steps) do
        await(runStep(logName, slowStepMs, step, i, total, setLabel))
      end
    end)
    :catch(function(err)
      local dtMs = math.floor((os.clock() - t0) * 1000)
      log.alarmF(logName, "CYCLE #%d FAIL dt=%d мс err=%s step=%s",
        cycleNo, dtMs, tostring(err), tostring(currentStepLabel))
    end)
    :finally(function()
      local dtMs = math.floor((os.clock() - t0) * 1000)
      log.infoF(logName, "CYCLE #%d END dt=%d мс", cycleNo, dtMs)
      inProgress       = false
      currentStepLabel = "-"
    end)
  end

  local function arm()
    setInterval(onTick, pollMs)
    log.info(logName, "setInterval зарегистрирован, TICK каждые " .. pollMs .. " мс")
    if opts.runImmediately then
      onTick()
    end
  end

  if opts.startOffsetMs and opts.startOffsetMs > 0 then
    -- Однократная задержка перед стартом, чтобы разнести тики планировщиков.
    -- Используем setTimeout один раз — это безопасно, это не вложенный interval.
    setTimeout(arm, opts.startOffsetMs)
  else
    arm()
  end
end

return M