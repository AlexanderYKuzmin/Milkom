-- flow_calc.lua
-- Расчёт мгновенного расхода воды по накопленному объёму:
--   схема «накопленный объём -> разница -> расход» для 22 расходомеров.
--
-- Алгоритм (каждые 3 с, интервал опроса SCADA):
--   1) Читаем из базы последнее значение объёма V_now (запись с максимальной
--      меткой времени) по каждому тегу *_Объем (momentApi.getLastRaw).
--      Если история недоступна — берём текущее live-значение тега, метка = now.
--   2) В памяти скрипта для каждого расходомера — скользящее окно точек
--      (t, V) за последние 60 секунд: добавляем (now, V_now), удаляем точки
--      старше now - 60 сек.
--   3) Если в окне есть точка на границе 60 сек (самая старая):
--        dV = V_now - V_old, dt = t_now - t_old,
--        Flow = dV / dt * 3600  [м3/ч]  (dt в миллисекундах), статус OK.
--   4) Окно ещё не набралось (первый запуск, < 60 сек данных):
--        Flow = 0, статус WARMUP.
--   5) V_now < V_old (сброс счётчика / перезапуск контроллера):
--        окно сбрасывается, накапливаем заново, статус RESET.
--   6) V_now == V_old: Flow = 0, статус OK (нормально при простое).
--
-- Результаты пишутся в виртуальные теги:
--   N_Расход         — расход, м3/ч (совпадает с cfg.flowRateTag)
--   N_Расход_Статус  — строковый статус: OK | WARMUP | RESET | NO_DATA
--
-- Стилистика async/await — как в dateHandler.lua / countDataPeriod.lua
-- (SimpLight 5.0): прямой await() внутри тела async-корутины, без обёрток.

local async     = require("async")
local tagApi    = require("simplight.api.channels")
local momentApi = require("moments")
local logger    = require("logger")

local M = {}

local LOG_TAG = "flow_calc"

local POLL_MS         = 3000          -- период расчёта (опрос SCADA — каждые 3 с)
local WINDOW_MS       = 60000         -- скользящее окно 60 секунд
local HISTORY_BACK_MS = 90000         -- глубина чтения истории для предпрогрева окна
local MS_PER_HOUR     = 3600000
local GOOD_QUALITY    = 0xC0

-- Статусы
local ST_OK      = "OK"
local ST_WARMUP  = "WARMUP"
local ST_RESET   = "RESET"
local ST_NO_DATA = "NO_DATA"

-- Конфигурация расходомеров: id, readingTag (modbus *_Объем), flowRateTag ("N_Расход")
local flowConfig = require("flow_meters_config")

-- ==== Состояние по расходомерам ====
-- m.queue  — буфер точек { t = <мс>, v = <м3> } (старые в начале)
-- m.head   — индекс первой (самой старой) валидной точки
-- m.count  — число точек в окне
-- m.status — последний статус (для дедупликации логов)
local meters = {}

for i, cfg in ipairs(flowConfig) do
  local n = tonumber(cfg.id:match("(%d+)$")) or i
  meters[#meters + 1] = {
    idx       = i,
    n         = n,
    id        = cfg.id,
    volumeTag = cfg.readingTag,                        -- "...Reg_R.SCo_Объем", м3
    flowTag   = cfg.flowRateTag or (n .. "_Расход"),   -- виртуальный приёмник
    statusTag = cfg.statusTag or (n .. "_Расход_Статус"),
    queue     = {},
    head      = 1,
    count     = 0,
    status    = nil,
  }
end

-- ==== Вспомогательные функции ====

local function nowMs()
  if time and time.now then return time.now() end
  return math.floor(os.time() * 1000)
end

local function toNum(v)
  if v == nil then return nil end
  return tonumber(v)
end

-- Добавление точки (t, v) в скользящее окно + удаление точек старше cutoff
local function pushPoint(m, t, v)
  table.insert(m.queue, { t = t, v = v })
  m.count = m.count + 1
  local cutoff = t - WINDOW_MS
  while m.count > 0 do
    local oldest = m.queue[m.head]
    if oldest.t < cutoff then
      m.queue[m.head] = nil
      m.head = m.head + 1
      m.count = m.count - 1
    else
      break
    end
  end
  -- Периодическая компактация буфера (освобожжаем сдвинутый head)
  if m.head > 64 then
    local q = {}
    for k = m.head, m.head + m.count - 1 do
      q[#q + 1] = m.queue[k]
    end
    m.queue = q
    m.head = 1
  end
end

-- Полная очистка окна (старт / сброс счётчика)
local function resetWindow(m)
  m.queue = {}
  m.head = 1
  m.count = 0
end

-- Последняя точка окна
local function lastPoint(m)
  if m.count == 0 then return nil end
  return m.queue[m.head + m.count - 1]
end

-- Самая старая точка окна
local function oldestPoint(m)
  if m.count == 0 then return nil end
  return m.queue[m.head]
end

-- Лог только при смене статуса (не засоряем журнал каждые 3 с)
local function setStatus(m, st)
  if m.status ~= st then
    logger.infoF(LOG_TAG, "%s (%s): статус %s -> %s",
      m.id, m.flowTag, tostring(m.status), st)
    m.status = st
  end
end

-- ==== Один проход расчёта по всем расходомерам ====
-- ВАЖНО (проверено на SimpLight 5.0): moments.* и tagApi.writeMany —
-- асинхронные; вызывать только через await() прямо в теле async-корутины.
local function tickOnce()
  async(function()
    local now = nowMs()

    -- 1) Читаем историю *_Объем за последние HISTORY_BACK_MS:
    --    это даёт V_now (запись с максимальной меткой времени) и предпрогревает
    --    окно точками за первые 60 с после старта скрипта.
    --    Ошибка чтения по одному расходомеру не должна останавливать остальные.
    local anyHistFail = false
    for _, m in ipairs(meters) do
      local ok, res = pcall(function()
        return await(momentApi.getLastRaw({
          channelName = m.volumeTag,
          start  = now - HISTORY_BACK_MS,
          ending = now,
        }))
      end)
      if not ok then
        anyHistFail = true
        logger.warnF(LOG_TAG, "%s: getLastRaw failed: %s", m.id, tostring(res))
      else
      -- Формат ответа устойчив к вариациям API:
      --  a) массив записей { {value=..., timestamp=...}, ... }
      --  b) одна запись   { value=..., timestamp=... }
      local lastRec
      if type(res) == "table" then
        if res.value ~= nil then
          lastRec = res
        else
          for _, rec in ipairs(res) do
            if type(rec) == "table" and rec.value ~= nil then
              lastRec = rec   -- последняя запись списка = максимальная метка
            end
          end
        end
      end
      if lastRec then
        local v = toNum(lastRec.value)
        local t = toNum(lastRec.timestamp or lastRec.time or lastRec.ms) or now
        if v ~= nil then
          m.lastVolume  = v
          m.lastVolTime = t
        end
      end
      end
    end

    -- 2) Фолбэк: если история недоступна — читаем live-значения тегов объёма
    if anyHistFail then
      local names = {}
      for _, m in ipairs(meters) do names[#names + 1] = m.volumeTag end
      local ok, results = pcall(function()
        return await(tagApi.readMany(names))
      end)
      if ok and type(results) == "table" then
        for _, m in ipairs(meters) do
          local r = results[m.idx]
          local v = r and toNum(r.value)
          if v ~= nil then
            m.lastVolume  = v
            m.lastVolTime = now
          end
        end
      else
        logger.warn(LOG_TAG, "readMany(volume) fallback failed")
      end
    end

    -- 3) Скользящее окно + расчёт расхода по каждому расходомеру
    local values = {}
    for _, m in ipairs(meters) do
      local flow, st

      if m.lastVolume == nil then
        -- нет данных объёма вообще
        flow, st = 0, ST_NO_DATA
        resetWindow(m)
      else
        local tNow = m.lastVolTime or now
        local last = lastPoint(m)

        if last and tNow <= last.t then
          -- база не обновилась (та же метка или старше) — новую точку не
          -- добавляем, пересчитываем расход по уже имеющемуся окну
        else
          local vPrev = last and last.v or nil

          -- Сброс счётчика / перезапуск контроллера: V_now < V_old
          if vPrev ~= nil and m.lastVolume < vPrev then
            logger.warnF(LOG_TAG, "%s: RESET: V_now=%s < V_old=%s, окно сброшено",
              m.id, tostring(m.lastVolume), tostring(vPrev))
            setStatus(m, ST_RESET)
            resetWindow(m)
          end

          pushPoint(m, tNow, m.lastVolume)
        end

        local old = oldestPoint(m)
        local cur = lastPoint(m)

        if old == nil or cur == nil or cur == old then
          -- окно ещё не набралось (первый запуск, < 60 сек данных)
          flow, st = 0, ST_WARMUP
        else
          local dt = cur.t - old.t
          local dV = cur.v - old.v
          if dt >= WINDOW_MS then
            -- в окне есть точка на границе 60 сек — считаем расход
            flow = dV / dt * MS_PER_HOUR   -- м3/ч (dt в мс)
            if dV == 0 then
              flow = 0                     -- простой — это нормально
            end
            st = ST_OK
          else
            flow, st = 0, ST_WARMUP
          end
        end
      end

      -- округление до 3 знаков (м3/ч)
      flow = math.floor(flow * 1000 + 0.5) / 1000

      setStatus(m, st)
      values[#values + 1] = { name = m.flowTag,   value = flow, quality = GOOD_QUALITY }
      values[#values + 1] = { name = m.statusTag, value = st,   quality = GOOD_QUALITY }
    end

    -- 4) Запись результатов одним writeMany
    if #values > 0 then
      local ok, err = pcall(function()
        await(tagApi.writeMany({ values = values }))
      end)
      if not ok then
        logger.warnF(LOG_TAG, "writeMany failed: %s", tostring(err))
      end
    end
  end):catch(function(err)
    local msg = tostring(err)
    if msg:find("context canceled", 1, true) then
      logger.warn(LOG_TAG, "tick cancelled by reload")
    else
      logger.errorF(LOG_TAG, "tick error: %s", msg)
    end
  end)
end

-- ==== Старт / стоп ====
local timerId = nil

function M.start(opts)
  opts = opts or {}
  if timerId then
    logger.warn(LOG_TAG, "already started")
    return
  end
  local period = tonumber(opts.pollMs) or POLL_MS

  logger.infoF(LOG_TAG, "=== start flow_calc: %d расходомеров, период %d мс, окно %d мс ===",
    #meters, period, WINDOW_MS)

  -- Первый проход сразу, далее — по таймеру.
  tickOnce()
  timerId = setInterval(tickOnce, period)
end

function M.stop()
  if timerId then
    clearInterval(timerId)
    timerId = nil
    logger.info(LOG_TAG, "stop(): interval cleared")
  end
end

-- Экспорт для тестов/отладки
M._meters      = meters
M._tickOnce    = tickOnce
M._pushPoint   = pushPoint
M._resetWindow = resetWindow
M.STATUSES     = { OK = ST_OK, WARMUP = ST_WARMUP, RESET = ST_RESET, NO_DATA = ST_NO_DATA }

return M
