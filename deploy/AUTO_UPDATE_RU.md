# Автообновление Proxima Hub на VPS

После первого запуска бота из `/root/proxima-hub` перенесите `deploy/auto-update.sh` в `/root/` и выполните в PuTTY под `root`:

```sh
command -v git >/dev/null || (apt-get update && apt-get install -y git)
bash /root/auto-update.sh install
```

После `AUTO-UPDATE READY` сервер примерно каждые две минуты проверяет ветку `experiment/proxima-hub`. Установка таймера сохраняет текущий релиз и ждёт следующего коммита.

Новый коммит собирается отдельно. Перед переключением сохраняется резервная копия в `/var/lib/proxima-hub-update/backups`. Compose использует существующие тома `proxima-hub` и настройки из `/root/proxima-hub/.env`. Если приложение не проходит проверку запуска, скрипт возвращает предыдущие образы. Восстановление базы из бэкапа выполняется отдельно, поскольку после запуска могли появиться новые записи.

Для первого обновления включите в ветку рабочие правки, которые сохранились только на VPS. Если скрипт обнаружит такие файлы, их имена будут в журнале. Изменения подключения томов, настроек подключения к базе, токена или состава сервисов требуют проверки и ручного развёртывания. Правки кода отправляйте в GitHub. `Proxima-Transfer` нужен для первоначального импорта.

```sh
systemctl status proxima-hub-update.timer --no-pager
journalctl -u proxima-hub-update.service -n 80 --no-pager
cd /root/proxima-hub && docker compose ps -a
```

После следующего `push` сервер проверит новый коммит. Повторную попытку для того же коммита можно запустить командой `/usr/local/sbin/proxima-hub-update retry`. Для паузы используйте `systemctl stop proxima-hub-update.timer`. Резервные копии хранятся до ручной очистки.
