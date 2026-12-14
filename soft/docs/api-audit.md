# Проверка интеграции Tokora API

Дата: 09.11.2026.

Исходный аудит использовал `tokora-openapi (1).json`. Текущая копия `docs/tokora-openapi.json` обновлена из `tokora-openapi (5).json`, Tokora API 1.0.0.

## Вывод

Бот использует API широко, основные сценарии реализованы аккуратно. Полного использования всех возможностей API через Telegram-меню нет: часть операций доступна только через универсальные команды или серверную CLI, часть намеренно заменена локальными действиями. Наличие маршрута в универсальной консоли не подтверждает полноценный пользовательский сценарий.

В текущей спецификации 85 путей и 109 операций. Универсальный планировщик разрешает 93 операции. Из них 64 доступны через `/op` и CLI, а 29 через CLI. Ещё 16 операций выполняются в управляемых сценариях бота и CLI.

## Исправленная ошибка

`proxima_bot/extended.py`, `ProximaApp.owner_action`, действие `post_resolve`:

- До исправления `POST /v1/posts/{id}/resolve` отправлял `{}`.
- В OpenAPI поле `resolution` обязательно и допускает только `not_published`.
- Теперь отправляется `{"resolution":"not_published"}`. Прежний запрос не соответствовал контракту и мог отклоняться сервером.
- Проверен существующий маршрут `post_go:resolve:ID`; новые кнопки и дополнительные сценарии не добавлялись.
- Добавлен `tests/test_api_audit.py`: вызов через callback и настоящий HTTP-клиент к локальному серверу, проверка тела по схеме и запрета операции участнику.

## Что сделано хорошо

- Bearer-аутентификация, отключённые перенаправления и явные таймауты HTTP.
- Учёт `Retry-After` и общая пауза клиента после 429. Изменяющие запросы по умолчанию не повторяются автоматически.
- Перед запуском задания сохраняются `requestId` и точный первый payload; неопределённый результат переводится в сверку, а не считается окончательной неудачей.
- Сверка по уникальному сохранённому имени, защита от привязки чужой задачи, раздельная обработка остановки, паузы и завершения.
- Перед запуском проверяются актуальные назначения и статусы аккаунтов; недоступность API не приравнивается к отсутствию аккаунтов.
- Поздняя проверка `settleUntil` учитывает миллисекунды и продолжается после завершения, не занимая место в очереди запуска.
- Общий кабинет и права владельца отделены от задач участников. Участник получает результаты своих заказов.
- Пагинация аккаунтов и результатов, ограничения объёма JSON и загружаемых файлов, обработка ответов без тела HTTP 204.
- Универсальные операции сверяются с OpenAPI по path/query/body, не принимают произвольные URL и требуют подтверждения изменений.
- Импорт с назначением получает подтверждённый `account.accountId` для каждой записи и не переносит чужие назначения. Ответ `ready:false` не считается готовой сессией.

## Намеренные отличия от полного API — оставлены как есть

| Операция | Поведение бота |
| --- | --- |
| `postTasks` | Запускается воркером из локальной очереди, универсальный прямой запуск закрыт. |
| `deleteAccountsById` | Удаление через карточку владельца после проверки локальной привязки. |
| `postSchedules` | Удалённое расписание не создаётся: время запуска хранится в локальной очереди SQLite. |
| `deleteTasksById` | Удалённая задача не удаляется: завершённый заказ можно скрыть в личном списке, история владельца сохраняется. |
| `postAccountsPurge` | Массовая очистка кабинета оставлена самому кабинету Tokora. |

При запуске из очереди `accountFolder` определяет воркер после сверки всех аккаунтов папки с назначенным пулом. Поля `checkerFolder`, `likerFolder`, `assets.folderIds` и `likersOnly` закрыты для обычных заказов. Общие фото включаются владельцем.

## Ограничения и качество, которые стоит учитывать

Это наблюдения, а не подтверждённые ошибки; реализация не менялась.

1. **Полнота интерфейса.** Низкоуровневое чтение комментариев/ответов аккаунта, отдельный лайк, бинарные архивы/NDJSON/превью и другие редкие операции часто требуют `/op` или CLI. Универсальный JSON-ответ не равен удобному экрану.
2. **Обрезанные списки.** Экран очереди публикаций запрашивает первые 15 записей без кнопки следующей страницы; списки черновиков, фото и шаблонов показывают первые 25. Полные данные можно получать универсальными операциями. Не менял UX без отдельного запроса.
3. **Экспорт участника.** CSV/TXT собирается из первых 2000 записей. Ограничение прямо показано в интерфейсе; нативные выгрузки API доступны владельцу через CLI.
4. **Автоматическая сверка запуска.** При отсутствии сохранённого внешнего ID просматривается не более трёх страниц по 100 задач; затем может потребоваться ручная сверка владельца. Это явный предел в коде, а не потеря состояния.
5. **Лимит запросов.** Есть реакция на 429 и `Retry-After`, но нет предварительного распределения бюджета 120 запросов/минуту на ключ. При большом числе пользователей, проверок и импорте возможны временные паузы.
6. **Диагностика.** Клиент использует `error.code`, HTTP-статус и задержку повтора; провайдерский `error.requestId`/`X-Request-Id` не сохраняется в `ApiError`. Это усложняет обращение в поддержку Tokora.
7. **Импорт.** TAR/GZIP доступны через нативный файловый импорт CLI без назначения. Для назначения конкретному Telegram ID локальный разбор намеренно поддерживает JSON/TXT/ZIP. Одиночная старая CLI-команда `import-account` допускает перенос назначения через `Store.assign`, пакетная — запрещает; без уточнения замысла это не менялось.

## Проверки и предел достоверности

- До изменения: 152 теста прошли.
- После изменения: 153 теста прошли, включая новую регрессию.
- `test_every_declared_operation_has_a_verified_route` проверяет 109 операций. Он отправляет 93 запроса на локальный HTTP-сервер и проверяет, что оставшиеся 16 операций закрыты в универсальном интерфейсе.
- Дополнительно сверены тела статических действий владельца с request-схемами, основные пути запуска/управления/сверки, отчёты, результаты, импорт и назначения.
- Проверка выполнялась по исходному коду, предоставленной спецификации и локальным тестам. Реальные задания, публикации, импорт и обращения к рабочему API Tokora не выполнялись. Действительность ключа, выданные scopes и фактическое поведение рабочего сервера не подтверждены.

## Матрица всех операций

Канал ниже относится к **универсальному** интерфейсу: `op/cli` — `/op` владельца и CLI; `cli` — серверная CLI (отдельный Telegram-экран может существовать); `managed` — отдельная логика бота; `cabinet` — кабинет Tokora.

| Метод и путь | operationId | Scope | Канал |
| --- | --- | --- | --- |
| `GET /v1/accounts` | `getAccounts` | `accounts:read` | op/cli |
| `DELETE /v1/accounts/check` | `deleteAccountsCheck` | `accounts:write` | op/cli |
| `GET /v1/accounts/check` | `getAccountsCheck` | `accounts:read` | op/cli |
| `POST /v1/accounts/check` | `postAccountsCheck` | `accounts:write` | op/cli |
| `POST /v1/accounts/import` | `postAccountsImport` | `accounts:write` | cli |
| `POST /v1/accounts/import/file` | `postAccountsImportFile` | `accounts:write` | cli |
| `POST /v1/accounts/purge` | `postAccountsPurge` | `accounts:write` | cabinet |
| `DELETE /v1/accounts/{id}` | `deleteAccountsById` | `accounts:write` | managed |
| `GET /v1/accounts/{id}` | `getAccountsById` | `accounts:read` | op/cli |
| `POST /v1/accounts/{id}/check` | `postAccountsByIdCheck` | `accounts:write` | op/cli |
| `POST /v1/accounts/{id}/profile/refresh` | `postAccountsByIdProfileRefresh` | `accounts:write` | op/cli |
| `PUT /v1/accounts/{id}/proxy` | `putAccountsByIdProxy` | `accounts:write` | cli |
| `GET /v1/accounts/{id}/videos/{video}/comments` | `getAccountsByIdVideosByVideoComments` | `videos:read` | op/cli |
| `PUT /v1/accounts/{id}/videos/{video}/comments/{cid}/like` | `putAccountsByIdVideosByVideoCommentsByCidLike` | `videos:write` | op/cli |
| `GET /v1/accounts/{id}/videos/{video}/comments/{cid}/replies` | `getAccountsByIdVideosByVideoCommentsByCidReplies` | `videos:read` | op/cli |
| `GET /v1/assets/{kind}` | `getAssetsByKind` | `materials:read` | op/cli |
| `PUT /v1/assets/{kind}` | `putAssetsByKind` | `materials:write` | op/cli |
| `POST /v1/links/resolve` | `postLinksResolve` | `videos:read` | op/cli |
| `DELETE /v1/photos` | `deletePhotos` | `materials:write` | op/cli |
| `GET /v1/photos` | `getPhotos` | `materials:read` | op/cli |
| `POST /v1/photos` | `postPhotos` | `materials:write` | cli |
| `DELETE /v1/photos/{id}` | `deletePhotosById` | `materials:write` | op/cli |
| `GET /v1/photos/{id}` | `getPhotosById` | `materials:read` | cli |
| `GET /v1/posts` | `getPosts` | `posts:read` | op/cli |
| `GET /v1/posts/drafts` | `getPostsDrafts` | `posts:read` | op/cli |
| `POST /v1/posts/drafts` | `postPostsDrafts` | `posts:write` | op/cli |
| `POST /v1/posts/drafts/bulk` | `postPostsDraftsBulk` | `posts:write` | op/cli |
| `POST /v1/posts/drafts/upload` | `postPostsDraftsUpload` | `posts:write` | cli |
| `DELETE /v1/posts/drafts/{id}` | `deletePostsDraftsById` | `posts:write` | op/cli |
| `GET /v1/posts/drafts/{id}` | `getPostsDraftsById` | `posts:read` | op/cli |
| `PATCH /v1/posts/drafts/{id}` | `patchPostsDraftsById` | `posts:write` | op/cli |
| `GET /v1/posts/drafts/{id}/frame` | `getPostsDraftsByIdFrame` | `posts:read` | cli |
| `GET /v1/posts/drafts/{id}/media` | `getPostsDraftsByIdMedia` | `posts:read` | cli |
| `POST /v1/posts/drafts/{id}/photos` | `postPostsDraftsByIdPhotos` | `posts:write` | cli |
| `DELETE /v1/posts/drafts/{id}/photos/{photoId}` | `deletePostsDraftsByIdPhotosByPhotoId` | `posts:write` | op/cli |
| `GET /v1/posts/drafts/{id}/photos/{photoId}/file` | `getPostsDraftsByIdPhotosByPhotoIdFile` | `posts:read` | cli |
| `GET /v1/posts/drafts/{id}/photos/{photoId}/thumb` | `getPostsDraftsByIdPhotosByPhotoIdThumb` | `posts:read` | cli |
| `GET /v1/posts/drafts/{id}/thumb` | `getPostsDraftsByIdThumb` | `posts:read` | cli |
| `POST /v1/posts/plan` | `postPostsPlan` | `posts:write` | op/cli |
| `GET /v1/posts/plan/latest` | `getPostsPlanLatest` | `posts:read` | op/cli |
| `DELETE /v1/posts/plan/{id}` | `deletePostsPlanById` | `posts:write` | op/cli |
| `GET /v1/posts/plan/{id}` | `getPostsPlanById` | `posts:read` | op/cli |
| `POST /v1/posts/plan/{id}/launch` | `postPostsPlanByIdLaunch` | `posts:write` | op/cli |
| `GET /v1/posts/queue` | `getPostsQueue` | `posts:read` | op/cli |
| `POST /v1/posts/queue/cancel-queued` | `postPostsQueueCancelQueued` | `posts:write` | op/cli |
| `POST /v1/posts/queue/clear-history` | `postPostsQueueClearHistory` | `posts:write` | op/cli |
| `POST /v1/posts/queue/pause` | `postPostsQueuePause` | `posts:write` | op/cli |
| `POST /v1/posts/queue/refresh` | `postPostsQueueRefresh` | `posts:write` | op/cli |
| `POST /v1/posts/queue/resume` | `postPostsQueueResume` | `posts:write` | op/cli |
| `GET /v1/posts/settings` | `getPostsSettings` | `posts:read` | op/cli |
| `PUT /v1/posts/settings` | `putPostsSettings` | `posts:write` | op/cli |
| `GET /v1/posts/summary` | `getPostsSummary` | `posts:read` | op/cli |
| `GET /v1/posts/templates` | `getPostsTemplates` | `posts:read` | op/cli |
| `POST /v1/posts/templates` | `postPostsTemplates` | `posts:write` | op/cli |
| `DELETE /v1/posts/templates/{id}` | `deletePostsTemplatesById` | `posts:write` | op/cli |
| `GET /v1/posts/{id}` | `getPostsById` | `posts:read` | op/cli |
| `POST /v1/posts/{id}/cancel` | `postPostsByIdCancel` | `posts:write` | op/cli |
| `POST /v1/posts/{id}/refresh` | `postPostsByIdRefresh` | `posts:write` | op/cli |
| `POST /v1/posts/{id}/resolve` | `postPostsByIdResolve` | `posts:write` | op/cli |
| `POST /v1/posts/{id}/retry` | `postPostsByIdRetry` | `posts:write` | op/cli |
| `GET /v1/posts/{id}/thumb` | `getPostsByIdThumb` | `posts:read` | cli |
| `DELETE /v1/presets` | `deletePresets` | `settings:write` | op/cli |
| `GET /v1/presets` | `getPresets` | `settings:read` | op/cli |
| `POST /v1/presets` | `postPresets` | `settings:write` | op/cli |
| `POST /v1/presets/apply` | `postPresetsApply` | `settings:write` | op/cli |
| `DELETE /v1/proxies` | `deleteProxies` | `proxies:write` | op/cli |
| `GET /v1/proxies` | `getProxies` | `proxies:read` | op/cli |
| `POST /v1/proxies` | `postProxies` | `proxies:write` | cli |
| `DELETE /v1/proxies/check` | `deleteProxiesCheck` | `proxies:write` | op/cli |
| `GET /v1/proxies/check` | `getProxiesCheck` | `proxies:read` | op/cli |
| `POST /v1/proxies/check` | `postProxiesCheck` | `proxies:write` | op/cli |
| `PATCH /v1/proxies/{id}` | `patchProxiesById` | `proxies:write` | cli |
| `GET /v1/schedules` | `getSchedules` | `tasks:read` | op/cli |
| `POST /v1/schedules` | `postSchedules` | `tasks:write` | managed |
| `DELETE /v1/schedules/{id}` | `deleteSchedulesById` | `tasks:write` | op/cli |
| `GET /v1/schedules/{id}` | `getSchedulesById` | `tasks:read` | op/cli |
| `GET /v1/settings` | `getSettings` | `settings:read` | op/cli |
| `PATCH /v1/settings` | `patchSettings` | `settings:write` | op/cli |
| `POST /v1/settings/reset` | `postSettingsReset` | `settings:write` | op/cli |
| `GET /v1/statistics` | `getStatistics` | `tasks:read` | op/cli |
| `GET /v1/tasks` | `getTasks` | `tasks:read` | op/cli |
| `POST /v1/tasks` | `postTasks` | `tasks:write` | managed |
| `POST /v1/tasks/feedwarm/forecast` | `postTasksFeedwarmForecast` | `tasks:read` | op/cli |
| `POST /v1/tasks/reply-links/resolve` | `postTasksReplyLinksResolve` | `tasks:read` | op/cli |
| `DELETE /v1/tasks/{id}` | `deleteTasksById` | `tasks:write` | managed |
| `GET /v1/tasks/{id}` | `getTasksById` | `tasks:read` | op/cli |
| `GET /v1/tasks/{id}/archive` | `getTasksByIdArchive` | `tasks:read` | cli |
| `GET /v1/tasks/{id}/collected/videos` | `getTasksByIdCollectedVideos` | `tasks:read` | op/cli |
| `GET /v1/tasks/{id}/entries` | `getTasksByIdEntries` | `tasks:read` | op/cli |
| `GET /v1/tasks/{id}/entries.ndjson` | `getTasksByIdEntriesNdjson` | `tasks:read` | cli |
| `GET /v1/tasks/{id}/history` | `getTasksByIdHistory` | `tasks:read` | cli |
| `GET /v1/tasks/{id}/like-topup` | `getTasksByIdLikeTopup` | `tasks:read` | op/cli |
| `GET /v1/tasks/{id}/likes.csv` | `getTasksByIdLikesCsv` | `tasks:read` | cli |
| `GET /v1/tasks/{id}/likes.txt` | `getTasksByIdLikesTxt` | `tasks:read` | cli |
| `GET /v1/tasks/{id}/links` | `getTasksByIdLinks` | `tasks:read` | cli |
| `POST /v1/tasks/{id}/pause` | `postTasksByIdPause` | `tasks:write` | op/cli |
| `GET /v1/tasks/{id}/publication-report` | `getTasksByIdPublicationReport` | `tasks:read` | op/cli |
| `POST /v1/tasks/{id}/reply-plan` | `postTasksByIdReplyPlan` | `tasks:read` | op/cli |
| `GET /v1/tasks/{id}/reply-topup` | `getTasksByIdReplyTopup` | `tasks:read` | op/cli |
| `GET /v1/tasks/{id}/report` | `getTasksByIdReport` | `tasks:read` | cli |
| `POST /v1/tasks/{id}/report/prepare` | `postTasksByIdReportPrepare` | `tasks:write` | op/cli |
| `POST /v1/tasks/{id}/resume` | `postTasksByIdResume` | `tasks:write` | op/cli |
| `POST /v1/tasks/{id}/stop` | `postTasksByIdStop` | `tasks:write` | op/cli |
| `GET /v1/tasks/{id}/texts` | `getTasksByIdTexts` | `tasks:read` | cli |
| `GET /v1/tasks/{id}/usernames.csv` | `getTasksByIdUsernamesCsv` | `tasks:read` | cli |
| `POST /v1/tasks/{id}/verify` | `postTasksByIdVerify` | `tasks:write` | op/cli |
