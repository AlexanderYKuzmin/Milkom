-- flow_meter_agg.lua
-- Агрегатор средних и максимальных расходов по одному расходомеру.
-- ВАЖНО: мгновенный расход НЕ вычисляется и НЕ пишется здесь —
-- он берётся из архива тега cfg.flowRateTag.
-- Какой тег является источником (см. flow_meters_config.lua):
--   * AGG_FROM_VIRTUAL_FLOW = true  -> ВИРТУАЛЬНЫЙ "N_Расход", который каждые
--     3 с пишет flow_calc.lua (расчёт «объём -> разница -> расход»). Конфликта
--     за запись нет: здесь источник только ЧИТАЕТСЯ из архива; пишет flow_calc.
--     Требуется saving.enabled = true у тегов N_Расход в СКАДА, иначе история
--     пуста и avg/max не посчитаются.
--   * AGG_FROM_VIRTUAL_FLOW = false -> modbus-тег контроллера "...SCo_Расход".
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
  -- КЛЮЧЕВОЕ (проверено на логах SimpLight 5.0):
  --  1) Нельзя оборачивать await() во вложенную ФУНКЦИЮ (pcall(function()
  --     await(...) end)) — await теряется на чужом фрейме Lua-стека:
  --     "attempt to call a non-function object".
  --  2) Нельзя вызывать moments.* через pcall(moments.getAverage, opts) с
  --     последующим await(result) в основном теле — этот вариант тоже даёт
  --     "attempt to call a non-function object" (моментный API возвращает не
  --     обычный промис, а объект, привязанный к текущему стеку корутины).
  --  Единственный рабочий паттерн — точно такой же, как в dateHandler.calcOneCounter
  --  (расчёты там проходят без ошибок): прямой вызов внутри тела async-корутины:
  --     local x = await(moments.getAverage(opts))
  --  Ошибки обрабатываются :catch() на уровне всего runOnce; при падении одного
  --  окна остальные окна этого счётера в этом цикле пропускаются, но следующий
  --  цикл (через POLL_MS) повторит попытку.
  function self.runOnce()
    return async(function()
      logger.infoF(cfg.id or "flow_meter_agg", "runOnce START")
      local now = time.now()
      local values = {}

      for _, w in ipairs(WINDOWS) do
        local opts = { channelName = cfg.flowRateTag, start = now - w.ms, ending = now }

        local avg  = await(moments.getAverage(opts))
        local maxV = await(moments.getMax(opts))

        if avg ~= nil and w.avg then
          values[#values + 1] = { name = w.avg, value = avg, quality = GOOD_QUALITY }
        else
          logger.warnF(cfg.id or "flow_meter_agg", "no avg data (%s, %dмс)",
            tostring(cfg.flowRateTag), w.ms)
        end
        if maxV ~= nil and w.max then
          values[#values + 1] = { name = w.max, value = maxV, quality = GOOD_QUALITY }
        else
          logger.warnF(cfg.id or "flow_meter_agg", "no max data (%s, %dмс)",
            tostring(cfg.flowRateTag), w.ms)
        end
      end

      if #values > 0 then
        await(tagApi.writeMany({ values = values }))
        logger.infoF(cfg.id or "flow_meter_agg", "runOnce OK: wrote %d tag(s)", #values)
      else
        logger.warnF(cfg.id or "flow_meter_agg", "runOnce: nothing to write")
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
