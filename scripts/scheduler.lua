-- scheduler.lua
local async   = require("async")
local promise = require("promise")
local logger  = require("logger")   -- было: local log = require("log")

local M = {}

local DEFAULT_POLL_MS   = 60000
local DEFAULT_SLOW_STEP = 2000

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
      logger.errorF(logName, "шаг ALARM %d/%d %s: %s",
        index, total, label, tostring(err))
    end)
    :finally(function()
      local dtMs = math.floor((os.clock() - t0) * 1000)
      if slowStepMs and dtMs >= slowStepMs then
        logger.warnF(logName, "шаг SLOW %d/%d %s dt=%d мс",
          index, total, label, dtMs)
      end
      setLabel("-")
      resolve()
    end)
  end)
end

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

  logger.infoF(logName,
    "START: шагов=%d, POLL_MS=%d, offset=%d мс",
    total, pollMs, opts.startOffsetMs or 0)

  local names = {}
  for i, step in ipairs(steps) do
    names[#names + 1] = string.format("%d) %s", i, tostring(step.name or ("step_" .. i)))
  end
  logger.info(logName, "шаги: " .. table.concat(names, "; "))

  local function onTick()
  logger.info(logName, "onTick вызван")
    if inProgress then
      skipCount = skipCount + 1
      logger.warnF(logName,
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
      logger.errorF(logName, "CYCLE #%d FAIL dt=%d мс err=%s step=%s",
        cycleNo, dtMs, tostring(err), tostring(currentStepLabel))
    end)
    :finally(function()
      local dtMs = math.floor((os.clock() - t0) * 1000)
      logger.infoF(logName, "CYCLE #%d END dt=%d мс", cycleNo, dtMs)
      inProgress       = false
      currentStepLabel = "-"
    end)
  end

  local function arm()
      logger.info(logName, "arm(): перед setInterval")
    setInterval(onTick, pollMs)
    logger.info(logName, "setInterval зарегистрирован, TICK каждые " .. pollMs .. " мс")
    if opts.runImmediately then
      onTick()
    end
  end

  if opts.startOffsetMs and opts.startOffsetMs > 0 then
      logger.info(logName, "Вызов arm в setTimeout")
    setTimeout(arm, opts.startOffsetMs)
  else
      logger.info(logName, "Вызов arm сразу")
    arm()
  end
end

return M
