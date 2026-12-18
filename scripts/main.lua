local logger = require("logger")
logger.info("main", "=== СТАРТ СКРИПТОВ ===")

local log = require("log")

--local stateHandling = require("stateHandling")
local dateHandler = require("dateHandler")
local traceHandler = require("traceHandler")

local flowMeterAgg  = require("flow_meter_agg")
local flowCalc      = require("flow_calc")      -- расход по объёму: накопленный объём -> разница -> м3/ч
local flowConfig    = require("flow_meters_config")
local flowScheduler = require("scheduler")

-- Создаём 22 экземпляра и передаём их в flowScheduler
local flowSteps = {}
for _, cfg in ipairs(flowConfig) do
  local agg = flowMeterAgg.new(cfg)
  flowSteps[#flowSteps+1] = { name = cfg.id .. ".flow", runOnce = agg.runOnce }
end

flowScheduler.start(flowSteps, {
  pollMs         = 60000,
  --startOffsetMs  = 10000,
  runImmediately = true,
  slowStepMs     = 2000,
  logName        = "flow_sched",
})

-- ==== Мгновенный расход по счётчикам объёма (22 расходомера) ====
-- Каждые 3 с читает из базы последнее значение *_Объем (м3), ведёт скользящее
-- окно точек (t, V) за 60 с и пишет Flow = dV/dt*3600000 в виртуальные теги
-- N_Расход (м3/ч). Статусы: WARMUP / OK / RESET (логируются, см. logger).
local calcSteps = flowCalc.makeSteps(flowConfig)

flowScheduler.start(calcSteps, {
  pollMs         = flowCalc.POLL_MS,   -- 3000 мс = период опроса контроллера СКАДА
  startOffsetMs  = 2000,               -- небольшой сдвиг относительно агрегатора
  runImmediately = false,
  slowStepMs     = 2500,               -- шаг дольше 2.5 с = риск наложения циклов
  logName        = "flow_calc_sched",
})

--stateHandling.start()

dateHandler.start()

setTimeout(function()
  local ok, err = pcall(function() traceHandler.start() end)
  if not ok then logger.error("main", "traceHandler START FAIL: " .. tostring(err)) end
end, 10000)
--traceHandler.start()
