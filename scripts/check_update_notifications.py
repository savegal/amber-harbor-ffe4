"""Exercise the installed timer in a disposable Git mirror, without Docker or Telegram."""
import json
import os
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DOCKER = """#!/bin/bash
set -eu
case " $* " in
    *" ps "*) printf 'postgres\\nsoft\\ntraffic\\nfunnel_bots\\n' ;;
    *" config "*) cat "$TEST_DIR/config.json" ;;
    *" build "*)
        if [[ $FAULT == build ]]; then echo 'Build failed with secret-key-123' >&2; exit 1; fi ;;
    *" touch "*) touch "$TEST_DIR/marked" ;;
    *" rm -f "*) rm -f "$TEST_DIR/marked" ;;
    *" logs "*) echo 'RuntimeError: failed bootstrap secret-key-123' ;;
    *" up "*)
        [[ -e $TEST_DIR/marked ]]
        if [[ $FAULT == startup && $* == *'/b/compose.yaml'* ]]; then
            echo 'Startup failed' >&2; exit 1
        fi ;;
    *) exit 99 ;;
esac
"""

TRANSPORT = '''
def deliver(token, owners, text):
    assert token == "secret-key-123" and owners == [42]
    if os.environ.get("FAULT") == "telegram":
        return False
    with open(os.environ["TEST_DIR"] + "/sent", "a") as out:
        out.write(json.dumps(text) + "\\n")
    return True
'''


def check(root):
    app, state, source = root / "app", root / "state", root / "source"
    installed = root / "installed"
    for folder in (app / "deploy", source / "deploy", source / "soft", source / "traffic", state):
        folder.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"], TEST_DIR=str(root))

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=source, text=True).strip()

    def run(args, events, *, fault="", failure=False):
        sent = root / "sent"
        sent.write_text("")
        result = subprocess.run(["bash", str(installed), *args], cwd=root, env=dict(env, FAULT=fault),
                                capture_output=True, text=True, timeout=12, check=False)
        assert (result.returncode != 0) == failure, result
        messages = [json.loads(line) for line in sent.read_text().splitlines()]
        assert len(messages) == len(events), (messages, result)
        for actual, expected in zip(messages, events):
            assert expected in actual and "secret-key-123" not in actual, (actual, expected)
        assert not (root / "marked").exists()
        assert not list(state.glob("journal.*"))
        return messages

    (root / "docker").write_text(DOCKER)
    (root / "docker").chmod(0o700)
    services = {s: {} for s in ("postgres", "soft", "traffic", "funnel_bots")}
    services["traffic"]["environment"] = {"BOT_TOKEN": "secret-key-123", "ADMIN_IDS": "42"}
    (root / "config.json").write_text(json.dumps({"services": services}))
    script = (ROOT / "deploy/auto-update.sh").read_text()
    script = script.replace("app=/root/proxima-hub", f"app={app}").replace(
        "state=/var/lib/proxima-hub-update", f"state={state}").replace(
        "installed=/usr/local/sbin/proxima-hub-update", f"installed={installed}").replace(
        "origin=https://github.com/savegal/amber-harbor-ffe4.git", f"origin={source}").replace(
        "[[ $EUID == 0 ]]", "true")
    assert "/var/lib/proxima-hub-update" not in script and "/root/proxima-hub" not in script
    (source / "deploy/auto-update.sh").write_text(script)
    installed.write_text(script)
    installed.chmod(0o700)
    helper = (ROOT / "traffic/owner_alerts.py").read_text()
    (source / "traffic/owner_alerts.py").write_text(helper.replace('if __name__ == "__main__":',
                                                                  TRANSPORT + '\nif __name__ == "__main__":'))
    (source / "soft/Dockerfile").touch()
    (source / "compose.yaml").touch()
    for folder in (app, source):
        (folder / "deploy/backup.sh").write_text('[[ $FAULT != backup && -e $TEST_DIR/marked ]]\n')
    git("init", "-q", "-b", "experiment/proxima-hub")
    git("add", ".")
    def revision():
        git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "--allow-empty", "-qm", "test")
        return git("rev-parse", "HEAD")
    current = revision()
    git("clone", "--bare", "-q", str(source), str(state / "repo"))
    active = state / "active"
    active.write_text(f"{current} initial\n")
    run(["upgrade", current], [])
    assert active.read_text() == f"{current} initial\n"
    run(["run"], [])
    target = revision()
    events = run(["run"], ["бот обновляется", "бот обновлён"])
    assert "Время" in events[1] and target[:9] in events[1]
    assert active.read_text() == f"{target} a\n"
    run(["run"], [])
    bad = revision()
    events = run(["run"], ["бот обновляется", "ошибка обновления"], fault="build", failure=True)
    assert "Build failed" in events[1]
    assert (state / "failed").read_text().strip() == bad
    run(["run"], [])
    run(["retry"], ["бот обновляется", "Резервная копия"], fault="backup", failure=True)
    messages = run(["retry"], ["бот обновляется", "предыдущая версия восстановлена"], fault="startup", failure=True)
    assert "failed bootstrap" in messages[1]
    assert active.read_text() == f"{target} a\n"
    run(["retry"], ["бот обновляется", "бот обновлён"])
    assert active.read_text() == f"{bad} b\n"
    newest = revision()
    run(["run"], [], fault="telegram")
    assert active.read_text() == f"{newest} a\n"
    source.rename(root / "offline")
    run(["run"], ["Проверка GitHub"], failure=True)
    run(["run"], [], failure=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        check(Path(folder))
    print("Update notifications OK")
