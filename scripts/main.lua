local logger = require("logger")
logger.info("main", "=== СТАРТ СКРИПТОВ ===")

local stateHandling = require("stateHandling")
local dateHandler = require("dateHandler")
local traceHandler = require("traceHandler")

local flowMeterAgg = require("flow_meter_agg")
local flowConfig   = require("flow_meters_config")
local flowScheduler = require("scheduler")

-- Создаём 22 экземпляра и передаём их в flowScheduler
local flowSteps = {}
for _, cfg in ipairs(flowConfig) do
  local agg = flowMeterAgg.new(cfg)
  flowSteps[#flowSteps+1] = { name = cfg.id .. ".flow", runOnce = agg.runOnce }
end

flowScheduler.start(flowSteps)

--stateHandling.start()
dateHandler.start()
traceHandler.start()
