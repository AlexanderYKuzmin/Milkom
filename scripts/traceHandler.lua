-- traceHandler.lua
-- Общая трасса: если хотя бы у одного расходомера включён показ трассы,
-- то общая трасса тоже включена. Иначе — выключена.
-- Читает N_Показать_трассу по всем расходомерам (1..22), пишет общие теги:
--   "Показать_трассу_общ"      — любой из 1..22
--   "Тв_Показать_трассу_общ"   — любой из 1..7, 22
--   "СП_Показать_трассу_общ"   — любой из 8..21
--   "Тр_19_20_21"              — любой из 19,20,21
--   "Тр_15_16_17"              — любой из 15,16,17
--   "Тр_13_14"                 — любой из 13,14
--   "Тр_8_9"                   — любой из 8,9
local async   = require("async")
local tagApi  = require("simplight.api.channels")
local events  = require("simp-events")
local logger  = require("logger")

local M = {}

local LOG_TAG = "traceHandler"
local QUALITY_GOOD = 0xC0

-- Общие теги-приёмники (виртуальные, без группы)
local TARGET_TAGS = {
    MAIN_COLLECTOR = "Показать_трассу_общ",
    TVOR_COLLECTOR = "Тв_Показать_трассу_общ",
    SP_COLLECTOR   = "СП_Показать_трассу_общ",
    TR_19_20_21    = "Тр_19_20_21",
    TR_15_16_17    = "Тр_15_16_17",
    TR_13_14       = "Тр_13_14",
    TR_8_9         = "Тр_8_9",
}

-- Номера расходомеров, у которых есть тег "Показать_трассу".
-- Все 22 — обычные независимые входные флаги; скрипт их не пишет.
local COUNTERS = {
  { n = 1  }, { n = 2  }, { n = 3  }, { n = 4  }, { n = 5  }, { n = 6  },
  { n = 7  }, { n = 8  }, { n = 9  }, { n = 10 }, { n = 11 }, { n = 12 },
  { n = 13 }, { n = 14 }, { n = 15 }, { n = 16 }, { n = 17 }, { n = 18 },
  { n = 19 }, { n = 20 }, { n = 21 }, { n = 22 },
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

-- Наборы для групповых условий
local TVOR_SET = {}   -- 1..7 и 22
for n = 1, 7 do TVOR_SET[n] = true end
TVOR_SET[22] = true

local SP_SET = {}     -- 8..21
for n = 8, 21 do SP_SET[n] = true end

local TR_SET_19_21 = {}   -- 19..21
for n = 19, 21 do TR_SET_19_21[n] = true end

local TR_SET_15_17 = {}   -- 15..17
for n = 15, 17 do TR_SET_15_17[n] = true end

local TR_SET_13_14 = {}   -- 13..14
for n = 13, 14 do TR_SET_13_14[n] = true end

local TR_SET_8_9 = {}     -- 8..9
for n = 8, 9 do TR_SET_8_9[n] = true end

-- Текущее состояние флагов по каждому тегу.
-- nil — ещё не было начального чтения.
local traceState = {}

-- Предыдущие записанные значения общих тегов, чтобы не писать лишний раз.
local lastValues = {}   -- [targetName] = boolean

-- === Вспомогательные функции ===

local function isTrue(v)
  if v == true then return true end
  local n = tonumber(v)
  return n ~= nil and n ~= 0
end

local function isGood(entry)
  return entry ~= nil and tonumber(entry.quality) == QUALITY_GOOD
end

-- === Вычисление значений общих тегов ===

local function anyTrue(filterFn)
  for _, c in ipairs(COUNTERS) do
    if (not filterFn or filterFn(c.n)) and traceState[c.traceTag] == true then
      return true
    end
  end
  return false
end

-- === Запись общих тегов (только изменившиеся) ===

local function writeGeneral()
  local current = {
    [TARGET_TAGS.MAIN_COLLECTOR] = anyTrue(nil),
    [TARGET_TAGS.TVOR_COLLECTOR] = anyTrue(function(n) return TVOR_SET[n] == true end),
    [TARGET_TAGS.SP_COLLECTOR]   = anyTrue(function(n) return SP_SET[n]   == true end),
    [TARGET_TAGS.TR_19_20_21]    = anyTrue(function(n) return TR_SET_19_21[n] == true end),
    [TARGET_TAGS.TR_15_16_17]    = anyTrue(function(n) return TR_SET_15_17[n] == true end),
    [TARGET_TAGS.TR_13_14]       = anyTrue(function(n) return TR_SET_13_14[n] == true end),
    [TARGET_TAGS.TR_8_9]         = anyTrue(function(n) return TR_SET_8_9[n]   == true end),
  }

  local values = {}
  for name, val in pairs(current) do
    if lastValues[name] ~= val then
      lastValues[name] = val
      values[#values + 1] = { name = name, value = val, quality = QUALITY_GOOD }
    end
  end

  if #values == 0 then
    return
  end

  async(function()
    -- ВАЖНО (проверено на SimpLight 5.0): await() нельзя ни оборачивать во
    -- вложенную функцию (pcall(function() await(...) end)), ни отрывать от
    -- вызова (local p = tagApi.writeMany(...); await(p)) — оба варианта дают
    -- "attempt to call a non-function object". Рабочий паттерн — прямой
    -- await(<async-вызов>) в теле корутины; ошибки ловятся :catch() ниже.
    await(tagApi.writeMany({ values = values }))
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

    for i, tag in ipairs(traceTagNames) do
      local entry = results and results[i]
      local val = false
      if isGood(entry) and isTrue(entry.value) then
        val = true
      end
      traceState[tag] = val
    end

    -- Заставляем writeGeneral записать начальные значения всех общих тегов
    lastValues = {}
    writeGeneral()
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
      handleChange(change.name, change.value)
    end
  end

  events.on("channelChanges", handler)
end

function M.stop()
  if handler then
    events.off("channelChanges", handler)
    handler = nil
    logger.info(LOG_TAG, "stop(): unsubscribed")
  end
end

return M
