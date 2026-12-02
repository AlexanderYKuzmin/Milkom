-- countDataPeriod.lua
-- Расчёт среднего, максимального и минимального архивных значений расхода
-- по одному расходомеру за период, плюс потребление по показаниям счётчика.
local async      = require("async")
local tagApi     = require("simplight.api.channels")
local momentApi  = require("moments")
local logger     = require("logger")

local M = {}

local LOG_TAG = "countDataPeriod"
local GOOD_QUALITY = 0xC0

local function toNum(v)
  if v == nil then return nil end
  local n = tonumber(v)
  if n ~= nil then return n end
  return nil
end

-- params = {
--   source         = "Тв_цех.FM-1.Reg_R.SCo_Расход",
--   volumeSource   = "Тв_цех.FM-1.Reg_R.SCo_Объем",
--   avgTag         = "1_Ср_расх_период",
--   maxTag         = "1_Макс_расх_период",
--   minTag         = "1_Мин_расх_период",
--   consumptionTag = "1_Потребление_период",
--   period         = { start = <ms>, finish = <ms> },
--   onDone         = function(ok, result) end,  -- опционально
-- }
function M.countDataPeriod(params)
  if type(params) ~= "table" then
    logger.warn(LOG_TAG, "params is not a table")
    return
  end

  local source = params.source
  local period = params.period or {}
  local tStart = tonumber(period.start)
  local tEnd   = tonumber(period.finish)

  if type(source) ~= "string" or source == "" then
    logger.warn(LOG_TAG, "source tag is not specified")
    return
  end

  if tStart == nil or tEnd == nil then
    logger.warnF(LOG_TAG, "invalid period: start=%s, finish=%s",
      tostring(period.start), tostring(period.finish))
    return
  end

  if tEnd <= tStart then
    logger.warnF(LOG_TAG, "finish <= start, skip: %d..%d", tStart, tEnd)
    return
  end

  logger.infoF(LOG_TAG, "start: source=%s, period=%d..%d",
    source, tStart, tEnd)

  async(function()
    local optsFlow = {
      channelName = source,
      start = tStart,
      ending = tEnd,
    }

    -- ВАЖНО (проверено на SimpLight 5.0): await() нельзя оборачивать во
    -- вложенную функцию pcall(function() ... await(...) end) — это ломает
    -- резолв корутины ("attempt to call a non-function object").
    -- Единственный рабочий паттерн — прямой await() в теле async-корутины
    -- (как в dateHandler.calcOneCounter). Ошибки ловятся :catch() ниже.

    -- ---- avg ----
    logger.infoF(LOG_TAG, "reading average for %s", source)
    local avg = await(momentApi.getAverage(optsFlow))
    logger.infoF(LOG_TAG, "getAverage -> %s", tostring(avg))

    -- ---- max ----
    logger.infoF(LOG_TAG, "reading max for %s", source)
    local max = await(momentApi.getMax(optsFlow))
    logger.infoF(LOG_TAG, "getMax -> %s", tostring(max))

    -- ---- min ----
    logger.infoF(LOG_TAG, "reading min for %s", source)
    local min = await(momentApi.getMin(optsFlow))
    logger.infoF(LOG_TAG, "getMin -> %s", tostring(min))

    local result = { avg = avg, max = max, min = min }

    if avg == nil then
      logger.warnF(LOG_TAG, "no archive data for average: %s", source)
    end
    if max == nil then
      logger.warnF(LOG_TAG, "no archive data for max: %s", source)
    end
    if min == nil then
      logger.warnF(LOG_TAG, "no archive data for min: %s", source)
    end

    -- ---- consumption ----
    local consumption
    if params.volumeSource and params.consumptionTag then
      local optsVol = { channelName = params.volumeSource, start = tStart, ending = tEnd }

      logger.infoF(LOG_TAG, "reading min/max volume for %s", params.volumeSource)

      local vMin = await(momentApi.getMin(optsVol))
      logger.infoF(LOG_TAG, "getMin(volume) -> %s", tostring(vMin))

      local vMax = await(momentApi.getMax(optsVol))
      logger.infoF(LOG_TAG, "getMax(volume) -> %s", tostring(vMax))

      if vMin == nil or vMax == nil then
        logger.warnF(LOG_TAG, "no archive data for volume: %s", params.volumeSource)
      else
        consumption = toNum(vMax) - toNum(vMin)
        if consumption == nil then
          logger.warnF(LOG_TAG, "cannot convert volume to number: min=%s max=%s",
            tostring(vMin), tostring(vMax))
          consumption = nil
        elseif consumption < 0 then
          logger.warnF(LOG_TAG, "negative consumption (%s), possible meter reset: %s",
            tostring(consumption), params.volumeSource)
          consumption = 0
        end
      end
      result.consumption = consumption
    end

    -- ---- build values ----
    local values = {}
    if params.avgTag and avg ~= nil then
      values[#values + 1] = { name = params.avgTag, value = avg, quality = GOOD_QUALITY }
    end
    if params.maxTag and max ~= nil then
      values[#values + 1] = { name = params.maxTag, value = max, quality = GOOD_QUALITY }
    end
    if params.minTag and min ~= nil then
      values[#values + 1] = { name = params.minTag, value = min, quality = GOOD_QUALITY }
    end
    if params.consumptionTag and consumption ~= nil then
      values[#values + 1] = { name = params.consumptionTag, value = consumption, quality = GOOD_QUALITY }
    end

    logger.infoF(LOG_TAG, "writeMany: %d tag(s), avg=%s max=%s min=%s cons=%s",
      #values, tostring(avg), tostring(max), tostring(min), tostring(consumption))

    if #values > 0 then
      await(tagApi.writeMany({ values = values }))
      logger.infoF(LOG_TAG, "writeMany OK: %d tag(s)", #values)
    else
      logger.warnF(LOG_TAG, "nothing to write (all results nil)")
    end

    logger.infoF(LOG_TAG, "done: %s [%d..%d]: avg=%s max=%s min=%s cons=%s",
      source, tStart, tEnd,
      tostring(avg), tostring(max), tostring(min), tostring(consumption))

    if type(params.onDone) == "function" then
      params.onDone(true, result)
    end
  end)
  :catch(function(err)
    local msg = tostring(err)
    if msg:find("context canceled", 1, true) then
      logger.warnF(LOG_TAG, "%s: отменено перезагрузкой", source)
    else
      logger.warnF(LOG_TAG, "async error: %s", msg)
    end
    if type(params.onDone) == "function" then
      params.onDone(false, err)
    end
  end)
end

return M
