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

  local function queryWindow(tagName, now, windowMs)
    local opts = { channelName = tagName, start = now - windowMs, ending = now }
    local avg, mx
    local ok
    ok, avg = pcall(function() return moments.getAverage(opts) end); if not ok then avg = nil end
    ok, mx  = pcall(function() return moments.getMax(opts) end);     if not ok then mx  = nil end
    return avg, mx
  end

  function self.runOnce()
    return async(function()
    logger.infoF(LOG_TAG, "runOnce START")  -- или print
      local now = time.now()
      local values = {}
      for _, w in ipairs(WINDOWS) do
        local avg, mx = queryWindow(cfg.flowRateTag, now, w.ms)
        if avg ~= nil and w.avg then values[#values+1] = { name = w.avg, value = avg, quality = GOOD_QUALITY } end
        if mx  ~= nil and w.max then values[#values+1] = { name = w.max, value = mx,  quality = GOOD_QUALITY } end
      end

      if #values > 0 then
        pcall(function() await(tagApi.writeMany({ values = values })) end)
      end
    end)
  end

  return self
end

return M
