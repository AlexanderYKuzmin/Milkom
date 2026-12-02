-- flow_meter_agg.lua
-- Агрегатор средних и максимальных расходов по одному расходомеру.
-- ВАЖНО: мгновенный расход НЕ вычисляется и НЕ пишется здесь —
-- он берётся из тега cfg.flowRateTag (его пишет оборудование/модуль).
-- Минимумы не считаются: в проекте нет тегов под min.
-- Модуль только читает архив flowRateTag и пишет avg/max в теги.

local async     = require("async")
local tagApi    = require("simplight.api.channels")
local time      = require("time")
local moments   = require("moments")
local logger  = require("logger")

local M = {}

local GOOD_QUALITY = 0xC0
local MS_PER_HOUR  = 3600000

-- cfg = {
--   id          = "FM-1",                    -- для логов
--   flowRateTag = "...",                     -- тег мгновенного расхода (ИСТОЧНИК для архива)
--   avg = { hour=..., day=..., month=..., year=... },
--   max = { hour=..., day=..., month=..., year=... },
-- }
function M.new(cfg)
  local self = {}

  local WINDOWS = {
    { avg = cfg.avg.hour,  max = cfg.max.hour,  ms = 1 * MS_PER_HOUR },
    { avg = cfg.avg.day,   max = cfg.max.day,   ms = 24 * MS_PER_HOUR },
    { avg = cfg.avg.month, max = cfg.max.month, ms = 30 * 24 * MS_PER_HOUR },
    { avg = cfg.avg.year,  max = cfg.max.year,  ms = 365 * 24 * MS_PER_HOUR },
  }

  -- ВАЖНО: moments.* и tagApi.writeMany в SimpLight — асинхронные функции.
  -- Их нельзя вызывать через "return moments.getX(opts)" без await: возвращается
  -- промис (таблица), который затем пишется в тег / приводит к отмене контекста
  -- ("context canceled"). Вызов должен быть внутри async-корутины и обязательно
  -- через await().
  --
  -- КЛЮЧЕВОЕ: все await() должны выполняться НЕПОСРЕДСТВЕННО в теле основной
  -- async-корутины. Если обернуть await() во вложенную обычную функцию
  -- (pcall(function() ... await(...) ... end)), то await() оказывается на новом
  -- Lua-стеке внутри чужого фрейма и SimpLight не может его резолвить —
  -- ошибка "attempt to call a non-function object". Именно поэтому здесь нет
  -- вспомогательной функции queryWindow: весь запрос окна расписан линейно
  -- внутри async(...), так же как в dateHandler.calcOneCounter (там ошибок нет).
  function self.runOnce()
    return async(function()
      logger.infoF(cfg.id or "flow_meter_agg", "runOnce START")
      local now = time.now()
      local values = {}

      for _, w in ipairs(WINDOWS) do
        local opts = { channelName = cfg.flowRateTag, start = now - w.ms, ending = now }

        -- getAverage: сам вызов moments.getAverage(opts) защищён pcall,
        -- а await() выполняется уже в теле основной корутины.
        local okA, avgOrErr = pcall(moments.getAverage, opts)
        if okA then
          local avg = await(avgOrErr)
          if avg ~= nil and w.avg then
            values[#values + 1] = { name = w.avg, value = avg, quality = GOOD_QUALITY }
          end
        else
          logger.warnF(cfg.id or "flow_meter_agg", "getAverage(%s, %dмс) failed: %s",
            tostring(cfg.flowRateTag), w.ms, tostring(avgOrErr))
        end

        -- getMax: аналогично
        local okM, maxOrErr = pcall(moments.getMax, opts)
        if okM then
          local mx = await(maxOrErr)
          if mx ~= nil and w.max then
            values[#values + 1] = { name = w.max, value = mx, quality = GOOD_QUALITY }
          end
        else
          logger.warnF(cfg.id or "flow_meter_agg", "getMax(%s, %dмс) failed: %s",
            tostring(cfg.flowRateTag), w.ms, tostring(maxOrErr))
        end
      end

      if #values > 0 then
        local okW, writePromise = pcall(tagApi.writeMany, { values = values })
        if okW then
          await(writePromise)
        else
          logger.warnF(cfg.id or "flow_meter_agg", "writeMany failed: %s", tostring(writePromise))
        end
      end
    end):catch(function(err)
      -- Страховка: ошибки отмены контекста при горячей перезагрузке не должны
      -- уходить в SDK-лог ("utils.lua:16: context canceled") без тега скрипта.
      local msg = tostring(err)
      if msg:find("context canceled", 1, true) then
        logger.warnF(cfg.id or "flow_meter_agg", "runOnce: отменено перезагрузкой")
      else
        logger.warnF(cfg.id or "flow_meter_agg", "runOnce error: %s", msg)
      end
    end)
  end

  return self
end

return M
