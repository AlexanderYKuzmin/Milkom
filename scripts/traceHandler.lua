-- traceHandler.lua
-- Общая трасса: если хотя бы у одного расходомера включён показ трассы,
-- то общая трасса тоже включена. Иначе — выключена.
-- Читает N_Показать_трассу по всем расходомерам, пишет
-- "Тв_Показать_трассу_общ" (boolean, virtual).
local async   = require("async")
local tagApi  = require("simplight.api.channels")
local events  = require("simp-events")
local logger  = require("logger")

local M = {}

local LOG_TAG = "traceHandler"
local QUALITY_GOOD = 0xC0

-- Общий тег-приёмник (виртуальный, без группы)
local TARGET_TAG = "Тв_Показать_трассу_общ"

-- Номера расходомеров, у которых есть тег "Показать_трассу".
-- Имя тега формируется как "<n>_Показать_трассу" (виртуальный тег, без группы).
local COUNTERS = {
  { n = 1  },
  { n = 2  },
  { n = 3  },
  { n = 4  },
  { n = 5  },
  { n = 6  },
  { n = 7  },
  -- { n = 8  },
  -- { n = 9  },
  -- { n = 10 },
  -- { n = 11 },
  -- { n = 12 },
  -- { n = 13 },
  -- { n = 14 },
  -- { n = 15 },
  -- { n = 16 },
  -- { n = 17 },
  -- { n = 18 },
  -- { n = 19 },
  -- { n = 20 },
  -- { n = 21 },
  { n = 22 },
}

for _, c in ipairs(COUNTERS) do
  c.traceTag = c.n .. "_Показать_трассу"
end

-- Быстрый поиск по имени тега
local traceTagSet = {}
local traceTagNames = {}
for _, c in ipairs(COUNTERS) do
  traceTagSet[c.traceTag] = c
  traceTagNames[#traceTagNames + 1] = c.traceTag
end

-- Текущее состояние флагов по каждому тегу.
-- nil — ещё не было начального чтения.
local traceState = {}

-- Предыдущее записанное значение общего тега, чтобы не писать лишний раз.
local lastGeneral = nil

-- === Вспомогательные функции ===

local function isTrue(v)
  if v == true then return true end
  local n = tonumber(v)
  return n ~= nil and n ~= 0
end

local function isGood(entry)
  return entry ~= nil and tonumber(entry.quality) == QUALITY_GOOD
end

-- === Запись общего тега (если изменилось) ===

local function writeGeneral()
  local general = false
  for _, c in ipairs(COUNTERS) do
    if traceState[c.traceTag] == true then
      general = true
      break
    end
  end

  if lastGeneral ~= nil and lastGeneral == general then
    return
  end
  lastGeneral = general

  --logger.infoF(LOG_TAG, "write %s = %s", TARGET_TAG, tostring(general))

  async(function()
    -- ВАЖНО: await() должен вызываться непосредственно в теле async-корутины.
    -- Обёртка pcall(function() await(...) end) ломает await ("attempt to call
    -- a non-function object"), поэтому защищаем сам вызов writeMany через
    -- pcall(tagApi.writeMany, ...), а await() оставляем в теле корутины.
    local ok, wp = pcall(tagApi.writeMany, {
      values = {
        { name = TARGET_TAG, value = general, quality = QUALITY_GOOD }
      }
    })
    if ok then
      await(wp)
    end
    --if not ok then
     -- logger.errorF(LOG_TAG, "writeMany FAILED for %s: %s", TARGET_TAG, tostring(wp))
    --else
     -- logger.infoF(LOG_TAG, "writeMany OK: %s = %s", TARGET_TAG, tostring(general))
    --end
  end):catch(function(err)
    local msg = tostring(err)
    if not msg:find("context canceled", 1, true) then
      logger.warnF(LOG_TAG, "writeGeneral error: %s", msg)
    end
  end)
end

-- === Начальное чтение ===

local function initialCheck()
  return async(function()
    local results = await(tagApi.readMany(traceTagNames))
    --if not results or #results < #traceTagNames then
      --logger.warnF(LOG_TAG,
       -- "initialCheck: readMany returned invalid result (%s of %d)",
      --  tostring(results and #results or 0), #traceTagNames)
     -- return
    --end

    for i, tag in ipairs(traceTagNames) do
      local entry = results[i]
      local val = false
      if isGood(entry) and isTrue(entry.value) then
        val = true
      end
      traceState[tag] = val
      --logger.infoF(LOG_TAG, "initial %s = %s (quality=%s)",
        --tag, tostring(val), tostring(entry and entry.quality))
    end

    lastGeneral = nil  -- заставим writeGeneral записать начальное значение
    --writeGeneral()
  end)
end

-- === Обработка изменения одного тега ===

local function handleChange(tagName, newValue)
  local c = traceTagSet[tagName]
  if not c then
    return
  end

  -- Считаем, что изменение пришло по good quality (иначе трактуем как false)
  local val = isTrue(newValue)

  if traceState[tagName] == val then
    return
  end
  traceState[tagName] = val
  --logger.infoF(LOG_TAG, "[%s] Показать_трассу = %s", c.n, tostring(val))

  writeGeneral()
end

-- === Старт/стоп ===

local handler

function M.start()
  logger.info(LOG_TAG, "=== start tracehandler ===")

  initialCheck()
    :catch(function(err)
      logger.warnF(LOG_TAG, "initialCheck error: %s", tostring(err))
    end)

  handler = function(event)
    local changes = event.changes or {}
    for _, change in ipairs(changes) do
      --logger.infoF(LOG_TAG, "channelChanges: %s = %s", tostring(change.name), tostring(change.value))
      handleChange(change.name, change.value)
    end
  end

  events.on("channelChanges", handler)
  --logger.info(LOG_TAG, "subscribed to channelChanges")
end

function M.stop()
  if handler then
    events.off("channelChanges", handler)
    handler = nil
    logger.info(LOG_TAG, "stop(): unsubscribed")
  end
end

return M
