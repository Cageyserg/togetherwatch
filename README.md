# TogetherWatch

Совместный просмотр видео (watch party): один пользователь загружает видео в комнату
или вставляет ссылку на YouTube / ru.yummyani.me, все подключившиеся смотрят его
абсолютно синхронно. Сервер — авторитетный источник состояния воспроизведения
(play/pause/seek/join синхронизируются сервером).

## Стек

- Node.js + Express
- socket.io (WebSocket-синхронизация)
- multer (multipart-загрузка видео)
- раздача видео через HTTP Range (206 Partial Content)
- hls.js (клиент) + собственный HLS-прокси `media.js` для YouTube/yummyani

## Запуск

```bash
npm install
npm start          # сервер на порту 3000 (или из переменной PORT)
PORT=8080 npm start  # свой порт
```

Клиент отдаётся из `public/` (Express.static), страница — `GET /`.

## Тесты

```bash
npm test           # smoke-тест: комнаты, загрузка, Range, сокет-протокол
npm run test:sync  # интеграционная проверка синхронизации (нужен запущенный сервер)
```

## HTTP API

| Метод | Путь | Описание |
|---|---|---|
| POST | `/api/rooms` | создать комнату → `{ roomId, joinUrl, hostToken }` |
| GET | `/api/rooms/:id` | состояние комнаты (см. ниже) |
| POST | `/api/rooms/:id/video` | multipart-загрузка видео, поле `file` (+ `hostToken` в теле, чтобы стать хостом) |
| GET | `/v/:roomId` | раздача видеофайла с поддержкой Range |
| GET | `/api/hls/:token/master.m3u8` | HLS-мастер-плейлист прокси-потока (YouTube/yummyani) |
| GET | `/api/hls/:token/v/:n.m3u8` | вариант-плейлист (конкретное качество) |
| GET | `/api/hls/:token/s/:name` / `/api/hls/:token/k/:name` | сегменты / ключи, Range-форвардинг |

Состояние комнаты (`GET /api/rooms/:id`):

```json
{
  "id": "K7QMX4ZT",
  "hasVideo": true,
  "video": { "name": "clip.mp4", "size": 123456, "mime": "video/mp4" },
  "hasStream": false,
  "stream": null,
  "state": "playing",
  "positionMs": 15230,
  "rate": 1,
  "updatedAt": 1734567890123,
  "host": { "id": "uploader", "name": "Host" },
  "participants": [{ "id": "socket-id", "name": "Саша", "isHost": false }]
}
```

`positionMs` вычисляется от серверных часов: `positionMs + (state==='playing' ? (now - serverTs) * rate : 0)`.

Пример Range-запроса:

```bash
curl -H 'Range: bytes=0-1023' http://localhost:3000/v/<roomId> -o /dev/null -D -
# → HTTP/1.1 206 Partial Content, Content-Range: bytes 0-1023/<size>
```

## Socket.io протокол (namespace `/`)

### Клиент → сервер

| Событие | Payload | Описание |
|---|---|---|
| `room:join` | `{ roomId, name }` | войти в комнату (опционально `hostToken` — если передан токен создателя, участники становятся хостом после загрузки видео) |
| `control:stream:set` | `{ url }` | включить поток YouTube / ru.yummyani.me (только хост; заменяет загруженное видео) |
| `control:play` | `{ positionMs, rate }` | только от хоста |
| `control:pause` | `{ positionMs }` | только от хоста |
| `control:seek` | `{ positionMs }` | только от хоста |
| `control:rate` | `{ rate }` | только от хоста |
| `control:transfer` | `{ participantId }` | только от хоста |
| `sync:request` | — | запросить текущее состояние |

### Сервер → клиент

| Событие | Payload |
|---|---|
| `room:joined` | `{ state, positionMs, rate, serverTs, participantId, isHost, host, participants, chat, hasStream, stream, video }` — снапшот с историей чата |
| `room:state` | `{ state, positionMs, rate, serverTs, host, participants, chat, hasStream, stream, video }` — снапшот |
| `room:event` | `{ type: 'join'\|'leave'\|'video:ready'\|'stream:ready'\|'control-transfer', ... }` |
| `chat:message` | `{ id, from, name, text, ts }` — новое сообщение чата (`from` = participantId отправителя) |
| `control:denied` | `{ reason }` — отправителю, который не является хостом |
| `stream:error` | `{ message }` — хосту: ссылку не удалось разобрать или поток недоступен |

Для `stream:ready` payload содержит `{ stream: { kind, title, durationMs, sourceUrl, proxyUrl } }`.

Для `control-transfer` payload содержит `newHost: { id, name }`.

### Хост-модель

- Комната имеет одного хоста. Хостом становится загрузивший видео (через `hostToken`,
  полученный при `POST /api/rooms`; до загрузки видео хоста нет, `state='idle'`).
- Контрольные события принимаются только от участника, чей `participantId` совпадает
  с `host.id`; остальные игнорируются (отправителю уходит `control:denied`).
- `control:transfer` от хоста передаёт права указанному участнику.
- Если хост покидает комнату, права переходят первому оставшемуся участнику
  (детерминированно, по времени подключения) с рассылкой `control-transfer`.

Комнаты живут в памяти процесса: при рестарте сервера все комнаты и загруженные
видеофайлы теряются (для такого интра-проекта это приемлемо; БД не используется).

## Поток: YouTube и ru.yummyani.me

Хост вставляет ссылку (`control:stream:set`), сервер разбирает её и проксирует HLS
через `/api/hls/:token/...`:

- **YouTube**: `watch?v=`, `youtu.be/`, `/shorts/`, `/embed/`, `/v/`, `/live/` —
  InnerTube API (iOS-клиент), мастер-плейлист и сегменты проксируются through сервер.
- **ru.yummyani.me**: `/catalog/item/<slug>` и `/catalog/item/<slug>/<N>`,
  опционально `?video_id=N` (точная озвучка/эпизод через `api.yani.tv/anime/<id>/videos`) —
  плейлист/видео CVH, HLS проксируется through сервер.

Клиент играет поток тем же hls.js-плеером, что и загруженное видео: вся синхронизация
(play/pause/seek) общая. Все запросы к upstream-источникам (YouTube, yani.tv,
cdnvideohub, okcdn) делает **сервер**, поэтому просмотр работает даже у зрителей,
у которых YouTube заблокирован — важно для развёртывания на рендер-серверах.
Требуется только исходящий доступ сервера к этим API; токенresolved-стрима живёт
6 часов без использования (TOKEN_TTL_MS), медиа-CSP разрешает `media-src 'self' blob:`.

Когда из комнаты выходит последний участник, она удаляется с задержкой
`ROOM_GRACE_MS` (по умолчанию 45 с, настраивается через переменную окружения):
за это время хост успевает перезагрузить страницу или вернуться по коду —
комната и её видео переживают короткий перерыв. Коды комнат — 8 символов
(`A-Z2-9`, ~8.5·10¹¹ вариантов). К API и сокет-соединениям применён
per-IP rate-limit (создание/загрузка комнат — 10 запросов/мин, подключения — 60/мин).
