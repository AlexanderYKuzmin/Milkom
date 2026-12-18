-- flow_calc.lua
-- Расчёт мгновенного расхода воды по накопленному объёму:
--   «накопленный объём -> разница -> расход»   (результат в м3/ч)
--
-- Алгоритм на каждый из 22 расходомеров, вызывается планировщиком каждые POLL_MS
-- (СКАДА опрашивает контроллер раз в 3 секунды):
--   1) из базы (архива) читается ПОСЛЕДНЕЕ значение тега объёма *_Объем —
--      запись с максимальной меткой времени: (t_now, V_now);
--   2) в памяти скрипта держится скользящее окно точек (t, V) за последние
--      WINDOW_MS = 60 секунд: при каждом вызове добавляется новая точка и
--      удаляются точки старше now - WINDOW_MS;
--   3) если в окне есть точка на границе окна (самая старая):
--        dV = V_now - V_old, dt = t_now - t_old
--        Flow = dV / dt * 3600000          (dt в миллисекундах -> м3/ч)
--      статус OK;
--   4) окно ещё не набралось (первый запуск, меньше 60 сек данных)
--      -> Flow = 0, статус WARMUP;
--   5) V_now < V_old (сброс счётчика / перезапуск контроллера)
--      -> окно сбрасывается, накопление начинается заново, статус RESET;
--   6) V_now == V_old -> Flow = 0, статус OK (норма при простое).
--
-- Читаемые теги источника: накопленный объём *_Объем (значение в м3).
-- Результат пишется в ВИРТУАЛЬНЫЕ теги N_Расход (1_Расход, 2_Расход, ...),
-- где N — номер расходомера. Исходные теги объёма скрипт НЕ пишет.
-- Если в конфигу задан cfg.statusTag, туда пишется числовой статус
-- (0=WARMUP, 1=OK, 2=RESET, 3=NO_DATA); если не задан — статус только логируется.
--
-- ВАЖНО про SimpLight 5.0 (проверено на других модулях проекта):
--   await() нельзя ни оборачивать во вложенную функцию
--   (pcall(function() await(...) end)), ни отрывать от вызова
--   (local p = api.f(...); await(p)) — оба варианта дают
--   "attempt to call a non-function object". Рабочий паттерн — прямой
--   await(<async-вызов>) в теле async-корутины; ошибки ловятся :catch()
--   на уровне всего прохода. Поэтому все обращения к базе/тегам здесь —
--   прямые await(...) внутри тел async-корутин.

local async   = require("async")
local tagApi  = require("simplight.api.channels")
local moments = require("moments")
local time    = require("time")
local logger  = require("logger")

local M = {}

-- ==================== НАСТРОЙКИ ====================

local POLL_MS       = 3000      -- период опроса контроллера СКАДА = шаг расчёта
local WINDOW_MS     = 60000     -- длина скользящего окна: 60 секунд
local BACKFILL_MS   = 90000     -- насколько вглубь истории читаем при старте
local MAX_POINTS    = 64        -- потолок размера очереди (60 сек / 3 сек ~ 21 точка)
local EPS_M3        = 1e-9      -- порог «равенства» показаний объёма (float)
local FLOW_DECIMALS = 3         -- округление результата (fractionDigits тегов = 3)
local GOOD_QUALITY  = 0xC0

-- Защита от «выбросов» расхода: если за окно получилось больше, чем
-- JUMP_FLOW_M3H (м3/ч), значение скорее всего вызвано сбоем связи/архива.
-- (SCALE_HIGH по проекту = 2 000 000 м3; dt >= POLL_MS -> верхняя оценка ~2.4e9 м3/ч.)
local JUMP_FLOW_M3H = 100000

-- Статусы расчёта (пишутся в statusTag как число, если он задан)
M.STATUS      = { WARMUP = 0, OK = 1, RESET = 2, NO_DATA = 3 }
M.STATUS_NAME = { [0] = "WARMUP", [1] = "OK", [2] = "RESET", [3] = "NO_DATA" }

-- ==================== ВСПОМОГАТЕЛЬНОЕ ====================

local function toNum(v)
  if v == nil then return nil end
  return tonumber(v)
end

local function round(x, digits)
  local mul = 10 ^ digits
  if x >= 0 then
    return math.floor(x * mul + 0.5) / mul
  end
  return -math.floor(-x * mul + 0.5) / mul
end

-- Скользящее окно точек (t, V); first/last — индексы head/tail.
local Queue = {}
Queue.__index = Queue

function Queue.new()
  return setmetatable({ buf = {}, first = 1, last = 0 }, Queue)
end

function Queue:len()
  return self.last - self.first + 1
end

function Queue:push(t, v)
  self.last = self.last + 1
  self.buf[self.last] = { t = t, v = v }
  while self:len() > MAX_POINTS do
    self.buf[self.first] = nil
    self.first = self.first + 1
  end
end

-- Удаляет точки строго старше cutoff, но оставляет минимум две точки,
-- чтобы всегда была «самая старая» точка на границе окна для формулы.
function Queue:trim(cutoff)
  while self:len() > 2 and self.buf[self.first].t < cutoff do
    self.buf[self.first] = nil
    self.first = self.first + 1
  end
end

function Queue:oldest()
  if self:len() < 1 then return nil end
  return self.buf[self.first]
end

function Queue:reset()
  self.buf = {}
  self.first = 1
  self.last = 0
end

-- Разворачивает ответ API истории в список {t=<мс>, v=<число>} по возрастанию t.
-- Поддерживает варианты ответа SDK: массив точек, {values|points|data|history={...}},
-- поля timestamp/time/datetime/date/ms/t и value/val/v.
local function normalizeHistory(res)
  local out = {}
  if type(res) ~= "table" then return out end

  local arr = res.values or res.points or res.data or res.history or res
  if type(arr) ~= "table" then return out end

  for _, p in ipairs(arr) do
    if type(p) == "table" then
      local t = toNum(p.timestamp or p.time or p.datetime or p.date or p.ms or p.t)
      local v = toNum(p.value or p.val or p.v)
      if t ~= nil and v ~= nil then
        out[#out + 1] = { t = t, v = v }
      end
    end
  end

  table.sort(out, function(a, b) return a.t < b.t end)
  return out
end

-- ==================== КЛАСС РАСХОДОМЕРА ====================

-- cfg = {
--   n          = 1,                             -- номер расходомера
--   id         = "FM-1",                        -- идентификатор (для логов)
--   volumeTag  = "Тв_цех.FM-1.Reg_R.SCo_Объем", -- ИСТОЧНИК: накопленный объём, м3
--   flowTag    = "1_Расход",                    -- ПРИЁМНИК: расход, м3/ч (виртуальный)
--   statusTag  = "1_Статус_расход",             -- необязательно: числовой статус
-- }
function M.new(cfg)
  assert(type(cfg) == "table", "flow_calc: cfg must be a table")

  local self = {}

  local label  = cfg.id or ("FM-" .. tostring(cfg.n or "?"))
  local logTag = "flow" .. tostring(cfg.n or "")
  local volTag = cfg.volumeTag
  local outTag = cfg.flowTag or (cfg.n and (cfg.n .. "_Расход"))
  local stTag  = cfg.statusTag

  local q          = Queue.new()   -- скользящее окно (t, V)
  local prevStatus = nil           -- предыдущий статус (дедупликация записей статуса)
  local histWarned = false         -- однократное предупреждение об отсутствии API истории

  self.flow   = nil
  self.status = nil

  -- ---------- ЯДРО: накопленный объём -> разница -> расход ----------
  local function compute(now, vNow)
    local oldestBefore = q:oldest()

    -- 5) сброс счётчика / перезапуск контроллера
    if oldestBefore ~= nil and vNow < oldestBefore.v - EPS_M3 then
      q:reset()
      q:push(now, vNow)
      logger.warnF(logTag, "%s: RESET объёма (%s < %s) — окно накопления сброшено",
        label, tostring(vNow), tostring(oldestBefore.v))
      return 0, M.STATUS.RESET
    end

    -- 2) добавляем точку и удаляем устаревшие
    q:push(now, vNow)
    q:trim(now - WINDOW_MS)

    local oldest = q:oldest()

    -- 4) окно ещё не набралось (первый запуск / нет данных за 60 сек)
    if oldest == nil or q:len() < 2 or (now - oldest.t) < POLL_MS then
      return 0, M.STATUS.WARMUP
    end

    -- 3) есть точка на границе окна -> разница -> расход
    local dtMs = now - oldest.t
    local dV   = vNow - oldest.v
    if dtMs <= 0 then
      return 0, M.STATUS.WARMUP
    end

    -- 6) V_now == V_old -> расход 0 (простой) — это нормально
    if math.abs(dV) <= EPS_M3 then
      return 0, M.STATUS.OK
    end

    if dV < 0 then
      -- несущественный минус (шумы АЦП) -> 0; существенный -> сброс счётчика
      if dV >= -EPS_M3 * 1000 then
        return 0, M.STATUS.OK
      end
      q:reset()
      q:push(now, vNow)
      logger.warnF(logTag, "%s: RESET (dV=%s) — окно накопления сброшено", label, tostring(dV))
      return 0, M.STATUS.RESET
    end

    local flow = dV / dtMs * 3600000.0   -- м3/мс -> м3/ч

    -- физически невозможный скачок -> окно некорректно, пересобираем его
    if flow > JUMP_FLOW_M3H then
      q:reset()
      q:push(now, vNow)
      logger.warnF(logTag, "%s: RESET (выброс расхода %s м3/ч), окно сброшено",
        label, tostring(flow))
      return 0, M.STATUS.RESET
    end

    return flow, M.STATUS.OK
  end

  -- ---------- Наполнение окна историей из базы (при старте) ----------
  -- Позволяет не ждать 60 секунд после запуска скрипта.
  -- Возвращает true, если в окне появились точки из истории.
  function self.backfill(now)
    return async(function()
      -- getHistory есть не во всех версиях SDK: пробуем синонимы по очереди
      local getter = moments.getHistory or moments.getPoints
                   or moments.getSamples or moments.getValues
      if type(getter) ~= "function" then
        if not histWarned then
          histWarned = true
          logger.warnF(logTag, "API истории недоступен — окно наберётся штатными " ..
            "вызовами за %d сек", math.floor(WINDOW_MS / 1000))
        end
        return false
      end

      local hist = normalizeHistory(await(getter({
        channelName = volTag,
        start = now - BACKFILL_MS,
        ending = now,
      })))

      if #hist == 0 then
        return false
      end

      local prevT, added = nil, 0
      for _, p in ipairs(hist) do
        if p.t <= now and p.t >= now - WINDOW_MS and p.t ~= prevT then
          q:push(p.t, p.v)
          prevT = p.t
          added = added + 1
        end
      end
      q:trim(now - WINDOW_MS)

      logger.infoF(logTag, "%s: backfill: точек в базе=%d, добавлено в окно=%d",
        label, #hist, added)
      return q:len() > 0
    end)
  end

  -- ---------- Один проход расчёта ----------
  function self.runOnce()
    return async(function()
      if type(volTag) ~= "string" or volTag == "" then
        logger.warnF(logTag, "%s: volumeTag не задан, пропуск", label)
        return
      end

      local now = toNum(time.now()) or (os.time() * 1000)

      -- Живое значение тега объёма: даёт и значение, и метку времени последней записи
      local live, liveTs = nil, nil
      local rr = await(tagApi.readMany({ volTag }))
      local e = rr and rr[1]
      if e ~= nil then
        live   = toNum(e.value)
        liveTs = toNum(e.timestamp)
      end

      -- 1) последнее значение объёма из базы = запись с максимальной меткой времени.
      --    Пробуем getLast*/last; если метода нет — fallback: среднее за один шаг
      --    опроса (за POLL_MS архивная запись одна, поэтому среднее = последнее).
      local vLast, tLast = nil, nil
      local lastGetter = moments.getLastValue or moments.getLast or moments.last
      if type(lastGetter) == "function" then
        local pts = normalizeHistory(await(lastGetter({
          channelName = volTag,
          start = now - 10 * WINDOW_MS,
          ending = now,
        })))
        local p = pts[#pts]
        if p ~= nil then
          vLast, tLast = p.v, p.t
        end
      end

      if vLast == nil then
        local avg = await(moments.getAverage({
          channelName = volTag,
          start = now - POLL_MS,
          ending = now,
        }))
        vLast = toNum(avg)
      end

      local vNow = vLast or live
      if vNow == nil then
        logger.warnF(logTag, "%s: NO_DATA (%s)", label, tostring(volTag))
        self.status = M.STATUS.NO_DATA
        if stTag and prevStatus ~= M.STATUS.NO_DATA then
          prevStatus = M.STATUS.NO_DATA
          await(tagApi.writeMany({ values = {
            { name = stTag, value = M.STATUS.NO_DATA, quality = GOOD_QUALITY } } }))
        end
        return
      end

      -- Время точки: предпочитаем метку из базы/тега, иначе wall clock
      local tNow = tLast or liveTs or now
      if tNow <= 0 or tNow > now + 5 * POLL_MS then
        tNow = now
      end

      -- 2) старт: пустое окно пробуем наполнить историей из базы
      if q:len() == 0 then
        await(self.backfill(tNow))
        local o = q:oldest()
        if o == nil or o.t >= tNow then
          q:reset()
          q:push(tNow, vNow)
        end
      end

      local flow, status = compute(tNow, vNow)
      flow = round(flow, FLOW_DECIMALS)

      self.flow   = flow
      self.status = status

      -- Вычисленное значение пишем в виртуальный тег N_Расход (+ статус, если задан)
      local values = {}
      if outTag then
        values[#values + 1] = { name = outTag, value = flow, quality = GOOD_QUALITY }
      end
      if stTag and prevStatus ~= status then
        values[#values + 1] = { name = stTag, value = status, quality = GOOD_QUALITY }
      end

      if #values > 0 then
        await(tagApi.writeMany({ values = values }))
      end

      if status ~= prevStatus then
        logger.infoF(logTag, "%s: %s flow=%.3f м3/ч pts=%d V=%s t=%s",
          label, M.STATUS_NAME[status], flow, q:len(), tostring(vNow), tostring(tNow))
      end
      prevStatus = status
    end):catch(function(err)
      local msg = tostring(err)
      if msg:find("context canceled", 1, true) then
        logger.warnF(logTag, "%s: проход отменён перезагрузкой", label)
      else
        logger.warnF(logTag, "%s: runOnce error: %s", label, msg)
      end
    end)
  end

  return self
end

-- ==================== ПАКЕТНЫЙ ЗАПУСК ДЛЯ ВСЕХ 22 ====================

-- Создаёт экземпляры по конфигу и возвращает шаги для scheduler.start():
--   steps[i] = { name = "FM-1.calc", runOnce = <fn>, instance = <obj> }
function M.makeSteps(configList)
  local steps = {}
  for _, cfg in ipairs(configList or {}) do
    local inst = M.new(cfg)
    steps[#steps + 1] = {
      name     = (cfg.id or ("FM-" .. tostring(cfg.n))) .. ".calc",
      runOnce  = inst.runOnce,
      instance = inst,
    }
  end
  logger.infoF("flow_calc", "makeSteps: расходомеров=%d, окно=%d мс, шаг=%d мс",
    #steps, WINDOW_MS, POLL_MS)
  return steps
end

M.POLL_MS   = POLL_MS
M.WINDOW_MS = WINDOW_MS

return M
