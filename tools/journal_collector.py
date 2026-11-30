#!/usr/bin/env python3
"""
Постоянный сборщик журнала отклонений напряжения для приложения Favorit.

Подключается к тому же MQTT-брокеру, что и приложение, ищет отклонения
(просадка, перенапряжение, пропадание, перекос фаз) и складывает их в
journal/YYYY-MM.json. Приложение при открытии скачивает эти файлы, поэтому
новый пользователь видит историю сразу после установки.

Запуск:
    python tools/journal_collector.py            # копить и писать файлы
    python tools/journal_collector.py --no-push  # без отправки в git

Параметры брокера берутся из MqttRepository.kt — отдельно хранить пароль
не нужно. Публикация — обычный git push (ключ уже настроен).
"""
from __future__ import annotations

import argparse
import signal
import datetime as dt
import json
import os
import pathlib
import re
import subprocess
import sys
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
REPO = pathlib.Path(os.environ.get("REPO_PATH") or ROOT)
JOURNAL_DIR = "journal"

LOW_V = 198.0
HIGH_V = 242.0
OUTAGE_V = 50.0
IMBALANCE_V = 40.0
SAMPLE_EVERY = 3.0          # как часто оцениваем значения
FLUSH_EVERY = 20.0          # как часто пишем файл
PUSH_EVERY = 15 * 60.0      # как часто отправляем в репозиторий


def broker_settings() -> tuple[str, int, str, str]:
    """Настройки брокера: сначала переменные окружения, потом исходник приложения."""
    host = os.environ.get("MQTT_HOST")
    port = os.environ.get("MQTT_PORT")
    user = os.environ.get("MQTT_USER")
    password = os.environ.get("MQTT_PASSWORD")
    if host and user and password:
        return host, int(port or 8883), user, password

    source_file = ROOT / "app/src/main/java/com/kgorbenko/favorit/data/MqttRepository.kt"
    if not source_file.exists():
        raise SystemExit(
            "не заданы MQTT_HOST / MQTT_USER / MQTT_PASSWORD, а исходника приложения рядом нет"
        )
    src = source_file.read_text("utf-8")

    def grab(name: str) -> str:
        m = re.search(rf'const val {name} = "([^"]+)"', src)
        if not m:
            raise SystemExit(f"не нашёл {name} в MqttRepository.kt")
        return m.group(1)

    url = grab("BROKER")
    host = url.split("://", 1)[1].split(":")[0]
    port = int(url.rsplit(":", 1)[1])
    return host, port, grab("USER"), grab("PASSWORD")


TOPICS = {
    "/modbus_devices/pzem_6l24/volt_A": (1, 0),
    "/modbus_devices/pzem_6l24/volt_B": (1, 1),
    "/modbus_devices/pzem_6l24/volt_C": (1, 2),
    "/egor/phase_a": (2, 0),
    "/egor/phase_b": (2, 1),
    "/egor/phase_c": (2, 2),
    "/max/phase_a": (3, 0),
    "/max/phase_b": (3, 1),
    "/max/phase_c": (3, 2),
}

lock = threading.Lock()
values: dict[tuple[int, int], float] = {}
last_seen: dict[tuple[int, int], float] = {}
open_events: dict[str, dict] = {}       # "q:p" -> событие
events: list[dict] = []

STALE_SEC = 180.0                       # столько ждём данных, прежде чем счесть пропаданием


def month_key(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts).strftime("%Y-%m")


def load_month(key: str) -> list[dict]:
    path = REPO / JOURNAL_DIR / f"{key}.json"
    if not path.exists():
        return []
    try:
        return json.loads(path.read_text("utf-8")).get("events", [])
    except Exception:
        return []


def save_month(key: str) -> None:
    folder = REPO / JOURNAL_DIR
    folder.mkdir(parents=True, exist_ok=True)
    month_events = [e for e in events if month_key(e["s"] / 1000) == key]
    payload = {"month": key, "updated": int(time.time() * 1000), "events": month_events}
    (folder / f"{key}.json").write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")), "utf-8"
    )


def classify(value: float | None) -> str | None:
    if value is None or value <= OUTAGE_V:
        return "OUTAGE"
    if value < LOW_V:
        return "LOW"
    if value > HIGH_V:
        return "HIGH"
    return None


def touch(q: int, p: int, kind: str, value: float) -> None:
    key = f"{q}:{p}"
    current = open_events.get(key)
    if current and current["k"] != kind:
        current["e"] = int(time.time() * 1000)
        open_events.pop(key, None)
        current = None
    if current is None:
        event = {
            "s": int(time.time() * 1000),
            "e": None,
            "q": q,
            "p": p,
            "k": kind,
            "min": round(value, 1),
            "max": round(value, 1),
        }
        events.append(event)
        open_events[key] = event
        print(f"начало {kind} очередь={q} фаза={p} {value:.1f} В", flush=True)
    else:
        current["min"] = round(min(current["min"], value), 1)
        current["max"] = round(max(current["max"], value), 1)


def close(q: int, p: int) -> None:
    key = f"{q}:{p}"
    current = open_events.pop(key, None)
    if current:
        current["e"] = int(time.time() * 1000)


def evaluate() -> None:
    now = time.time()
    with lock:
        for q in (1, 2, 3):
            phases = [values.get((q, p)) for p in (0, 1, 2)]
            for p, value in enumerate(phases):
                if value is not None:
                    last_seen[(q, p)] = now
                    kind = classify(value)
                    if kind:
                        touch(q, p, kind, value)
                    else:
                        close(q, p)
                    continue
                seen = last_seen.get((q, p))
                # данных ещё не было — это не пропадание
                if seen is None:
                    continue
                if now - seen > STALE_SEC:
                    touch(q, p, "NODATA", 0.0)
            present = [v for v in phases if v is not None]
            if len(present) >= 2 and max(present) - min(present) >= IMBALANCE_V:
                touch(q, -1, "IMBALANCE", max(present))
            else:
                close(q, -1)


def flush(push: bool) -> None:
    with lock:
        months = {month_key(e["s"] / 1000) for e in events}
    for key in months or {dt.datetime.now().strftime("%Y-%m")}:
        save_month(key)
    if not push:
        return
    git = ["git", "-C", str(REPO)]

    def run(*args: str, check: bool = True):
        return subprocess.run(git + list(args), check=check,
                              capture_output=True, text=True)

    # Пока смена идёт, в репозиторий пишет и публикатор версий: без подтягивания
    # чужих коммитов push отклоняется как non-fast-forward и журнал перестаёт
    # обновляться до конца смены. Поэтому каждый раз: fetch → reset --soft → push.
    for attempt in range(1, 4):
        try:
            run("fetch", "-q", "origin", "main")
            run("reset", "-q", "--soft", "origin/main")
            run("add", JOURNAL_DIR)
            has_changes = run("diff", "--cached", "--quiet", check=False).returncode != 0
            if not has_changes:
                return
            stamp = dt.datetime.now().strftime("%Y-%m-%d %H:%M")
            run("-c", "user.name=astrd78", "-c", "user.email=mr.asteroid@gmail.com",
                "commit", "-q", "-m", f"Журнал отклонений: обновлён {stamp}")
            run("push", "-q", "origin", "HEAD:main")
            print("история отправлена в репозиторий", flush=True)
            return
        except Exception as error:      # noqa: BLE001
            print(f"git, попытка {attempt}: {error}", flush=True)
            time.sleep(5)



def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-push", action="store_true", help="не отправлять в git")
    args = parser.parse_args()

    global events
    now_month = dt.datetime.now().strftime("%Y-%m")
    events = load_month(now_month)
    print(f"загружено событий за текущий месяц: {len(events)}", flush=True)

    import paho.mqtt.client as mqtt

    host, port, user, password = broker_settings()

    def on_connect(client, _userdata, _flags, rc):
        print(f"подключился к {host}:{port} (rc={rc})", flush=True)
        for topic in TOPICS:
            client.subscribe(topic)

    def on_message(_client, _userdata, msg):
        try:
            number = float(msg.payload.decode().strip().strip('"'))
        except Exception:
            return
        with lock:
            values[TOPICS[msg.topic]] = number

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
    client.username_pw_set(user, password)
    client.tls_set()
    client.on_connect = on_connect
    client.on_message = on_message
    # брокер отвечает на подключение по 10-13 секунд: переподключаемся с нарастающей паузой,
    # чтобы не устраивать лавину TLS-хендшейков
    client.reconnect_delay_set(min_delay=5, max_delay=120)
    delay = 5
    for attempt in range(1, 13):
        try:
            client.connect(host, port, 60)
            break
        except Exception as error:      # noqa: BLE001
            print(f"подключение не удалось ({error}), пауза {delay} с", flush=True)
            time.sleep(delay)
            delay = min(delay * 2, 120)
    else:
        print("брокер недоступен, смена завершена", flush=True)
        return 1
    client.loop_start()

    # при остановке смены закрываем сессию по-человечески, а не обрывом
    def shutdown(_signum=None, _frame=None):
        try:
            client.disconnect()
            client.loop_stop()
        finally:
            flush(push=not args.no_push)
        print("смена завершена, сессия закрыта", flush=True)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, shutdown)

    last_flush = last_push = time.time()
    try:
        while True:
            time.sleep(SAMPLE_EVERY)
            try:
                evaluate()
            except Exception as error:      # noqa: BLE001
                print(f"оценка: {error}", flush=True)
            now = time.time()
            if now - last_flush >= FLUSH_EVERY:
                flush(push=False)
                last_flush = now
            if not args.no_push and now - last_push >= PUSH_EVERY:
                flush(push=True)
                last_push = now
    except KeyboardInterrupt:
        flush(push=not args.no_push)
        client.loop_stop()
        print("остановлен", flush=True)


if __name__ == "__main__":
    sys.exit(main())
