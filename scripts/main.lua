local logger = require("logger")
logger.info("main", "=== СТАРТ СКРИПТОВ ===")

local log = require("log")

--local stateHandling = require("stateHandling")
local dateHandler = require("dateHandler")
local traceHandler = require("traceHandler")

local flowMeterAgg = require("flow_meter_agg")
local flowConfig   = require("flow_meters_config")
local flowScheduler = require("scheduler")
local flowCalc     = require("flow_calc")

-- Расчёт мгновенного расхода по объёму: накопленный объём -> разница -> расход.
-- Каждые 3 с читает *_Объем из базы, ведёт окно 60 с, пишет N_Расход (м3/ч).
--local okFlowCalc, errFlowCalc = pcall(function() flowCalc.start({ pollMs = 3000 }) end)
--if not okFlowCalc then
--  logger.error("main", "flow_calc START FAIL: " .. tostring(errFlowCalc))
--end
flowScheduler.start(
  { { name = "flow_calc.tick", runOnce = flowCalc.tickOnce } },
  {
    pollMs = 3000,
    logName = "flow_calc_sched",
    runImmediately = true,
  }
)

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

--stateHandling.start()

dateHandler.start()

setTimeout(function()
  local ok, err = pcall(function() traceHandler.start() end)
  if not ok then logger.error("main", "traceHandler START FAIL: " .. tostring(err)) end
end, 10000)
--traceHandler.start()
