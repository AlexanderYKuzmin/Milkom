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

-- Создаём 22 экземпляра и передаём их в flowScheduler.
-- Источник avg/max = cfg.flowRateTag: если в flow_meters_config.lua включён
-- AGG_FROM_VIRTUAL_FLOW, это ВИРТУАЛЬНЫЙ тег "N_Расход", который пишет
-- flow_calc.lua (см. комментарии там). Конфликта за тег нет: flow_calc только
-- ПОСЛЕДНИМ пишет в N_Расход, агрегатор его только ЧИТАЕТ из архива и пишет
-- свои avg/max в другие теги. Но есть порядок запуска (см. ниже):
local aggFromVirtual = rawget(flowConfig, "M_AGG_FROM_VIRTUAL_FLOW") == true

local flowSteps = {}
for _, cfg in ipairs(flowConfig) do
  local agg = flowMeterAgg.new(cfg)
  flowSteps[#flowSteps+1] = { name = cfg.id .. ".flow", runOnce = agg.runOnce }
end

-- ==== Мгновенный расход по счётчикам объёма (22 расходомера) ====
-- Каждые 3 с читает из базы последнее значение *_Объем (м3), ведёт скользящее
-- окно точек (t, V) за 60 с и пишет Flow = dV/dt*3600000 в виртуальные теги
-- N_Расход (м3/ч). Статусы: WARMUP / OK / RESET (логируются, см. logger).
-- ЗАПУСКАЕМ ПЕРВЫМ: при aggFromVirtual=true агрегатор avg/max читает историю
-- N_Расход — поток данных должен начаться до первого прохода агрегатора.
local calcSteps = flowCalc.makeSteps(flowConfig)

flowScheduler.start(calcSteps, {
  pollMs         = flowCalc.POLL_MS,   -- 3000 мс = период опроса контроллера СКАДА
  startOffsetMs  = 2000,               -- небольшой сдвиг относительно агрегатора
  runImmediately = false,
  slowStepMs     = 2500,               -- шаг дольше 2.5 с = риск наложения циклов
  logName        = "flow_calc_sched",
})

-- Агрегатор avg/max: интервал 60 с.
-- Если источник — виртуальный N_Расход, стартуем его с задержкой, чтобы к
-- первому проходу (runImmediately) в окне уже были точки расхода; иначе он
-- просто получит пустой avg/max в первом цикле и предупреждение в лог.
flowScheduler.start(flowSteps, {
  pollMs         = 60000,
  startOffsetMs  = aggFromVirtual and 15000 or nil,
  runImmediately = true,
  slowStepMs     = 2000,
  logName        = "flow_sched",
})

-- ВНИМАНИЕ (dateHandler.lua): периодические avg/max/min по датам там считаются
-- ПО modbus-тегам SCo_Расход / SCo_Объем (свои пути, cfg не использует) —
-- переключение агрегатора на N_Расход на него не влияет. Если dateHandler
-- тоже перевести на N_Расход, архив SCo_Расход можно полностью отключить.

--stateHandling.start()

dateHandler.start()

setTimeout(function()
  local ok, err = pcall(function() traceHandler.start() end)
  if not ok then logger.error("main", "traceHandler START FAIL: " .. tostring(err)) end
end, 10000)
--traceHandler.start()
