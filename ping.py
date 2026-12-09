#!/usr/bin/env python
"""FamilyPing: consent-based location requests over MQTT for Termux."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import queue
import secrets
import shutil
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt


DEFAULT_BROKER = "broker.hivemq.com"
CONFIG_PATH = Path.home() / ".familyping_config.json"
LOCATION_TIMEOUT_SECONDS = 20
OFFLINE_SAMPLE_INTERVAL_SECONDS = 30 * 60
OFFLINE_HISTORY_PATH = Path.home() / ".familyping_offline_history.json"


def timestamp_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def format_local_timestamp(value: Any) -> str:
    if not isinstance(value, str):
        return "unknown"
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    except ValueError:
        return value


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Send a consent-based location ping between paired Termux devices."
    )
    parser.add_argument("--role", choices=("parent", "child"), required=True)
    parser.add_argument("--pairing-code", help="Pairing code received out-of-band")
    parser.add_argument("--secret", help="Optional additional shared secret")
    parser.add_argument("--broker", help=f"MQTT broker host (default: {DEFAULT_BROKER})")
    parser.add_argument(
        "--transport",
        choices=("tls", "tcp"),
        help="Broker transport (TLS on port 8883 by default)",
    )
    parser.add_argument("--port", type=int, help="Override the broker port")
    parser.add_argument(
        "--config",
        type=Path,
        default=CONFIG_PATH,
        help=f"Config file path (default: {CONFIG_PATH})",
    )
    return parser.parse_args()


def load_config(path: Path) -> dict[str, Any]:
    try:
        with path.open(encoding="utf-8") as config_file:
            config = json.load(config_file)
    except FileNotFoundError:
        return {}
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Cannot read config {path}: {exc}") from exc
    if not isinstance(config, dict):
        raise RuntimeError(f"Config {path} must contain a JSON object")
    return config


def save_config(path: Path, config: dict[str, Any]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
        try:
            path.chmod(0o600)
        except OSError:
            pass
    except OSError as exc:
        raise RuntimeError(f"Cannot save config {path}: {exc}") from exc


def resolve_config(args: argparse.Namespace) -> tuple[dict[str, Any], bool]:
    config = load_config(args.config)
    created_pairing = False

    pairing_code = args.pairing_code or config.get("pairing_code")
    if not pairing_code:
        if args.role == "child":
            raise RuntimeError(
                "No pairing code configured. Ask the parent for the code, then run "
                "`python ping.py --role child --pairing-code '<code>'`."
            )
        pairing_code = "fp-" + secrets.token_urlsafe(24)
        created_pairing = True

    secret = args.secret if args.secret is not None else config.get("secret", "")
    if not isinstance(pairing_code, str) or not pairing_code.strip():
        raise RuntimeError("The pairing code must be a non-empty string")
    if not isinstance(secret, str):
        raise RuntimeError("The configured secret must be a string")

    transport = args.transport or config.get("transport", "tls")
    if transport not in ("tls", "tcp"):
        raise RuntimeError("Configured transport must be 'tls' or 'tcp'")
    broker = args.broker or config.get("broker", DEFAULT_BROKER)
    if not isinstance(broker, str) or not broker.strip():
        raise RuntimeError("The broker host must be a non-empty string")
    port = args.port or config.get("port") or (8883 if transport == "tls" else 1883)
    if not isinstance(port, int) or not 1 <= port <= 65535:
        raise RuntimeError("The broker port must be between 1 and 65535")

    resolved = {
        "pairing_code": pairing_code.strip(),
        "secret": secret,
        "broker": broker.strip(),
        "transport": transport,
        "port": port,
    }
    save_config(args.config, resolved)
    return resolved, created_pairing


def topic_namespace(pairing_code: str, secret: str) -> str:
    material = f"FamilyPing:v1:{pairing_code}:{secret}".encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def load_offline_state() -> dict[str, Any]:
    try:
        with OFFLINE_HISTORY_PATH.open(encoding="utf-8") as state_file:
            state = json.load(state_file)
    except FileNotFoundError:
        return {"last_known": None, "pending": None}
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Cannot read offline history {OFFLINE_HISTORY_PATH}: {exc}") from exc
    if (
        not isinstance(state, dict)
        or (state.get("last_known") is not None and not isinstance(state["last_known"], dict))
        or (state.get("pending") is not None and not isinstance(state["pending"], dict))
    ):
        raise RuntimeError(f"Offline history {OFFLINE_HISTORY_PATH} has an invalid format")
    return state


def save_offline_state(state: dict[str, Any]) -> None:
    temporary_path = OFFLINE_HISTORY_PATH.with_suffix(".tmp")
    try:
        OFFLINE_HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        temporary_path.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        try:
            temporary_path.chmod(0o600)
        except OSError:
            pass
        temporary_path.replace(OFFLINE_HISTORY_PATH)
    except OSError as exc:
        raise RuntimeError(f"Cannot save offline history {OFFLINE_HISTORY_PATH}: {exc}") from exc


def make_client(
    config: dict[str, Any],
    *,
    on_connect: Any,
    on_disconnect: Any,
    on_subscribe: Any,
    on_message: Any,
) -> mqtt.Client:
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"familyping-{secrets.token_hex(8)}",
        protocol=mqtt.MQTTv311,
        reconnect_on_failure=True,
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    if config["transport"] == "tls":
        client.tls_set()
    return client


def start_client(client: mqtt.Client, config: dict[str, Any]) -> None:
    try:
        client.connect_async(config["broker"], config["port"], keepalive=15)
        client.loop_start()
    except (OSError, mqtt.MQTTException) as exc:
        raise RuntimeError(f"Could not connect to MQTT broker: {exc}") from exc


def reason_failed(reason_code: Any) -> bool:
    return bool(getattr(reason_code, "is_failure", False))


def run_child(config: dict[str, Any], cmd_topic: str, res_topic: str) -> None:
    if not shutil.which("termux-location"):
        raise RuntimeError("termux-location is missing; install Termux:API and grant location access.")
    wake_lock = shutil.which("termux-wake-lock")
    if not wake_lock:
        raise RuntimeError("termux-wake-lock is missing; install Termux:API/Termux tools.")

    subscribed = threading.Event()
    connected = threading.Event()
    stopping = threading.Event()
    worker_lock = threading.Lock()
    state_lock = threading.Lock()
    offline_state = load_offline_state()
    disconnect_timestamp: list[str | None] = [None]

    def on_connect(
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        if reason_failed(reason_code):
            print(f"MQTT connection refused: {reason_code}", file=sys.stderr, flush=True)
            return
        connected.set()
        result, _mid = client.subscribe(cmd_topic, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            print(f"Could not subscribe to ping topic (error {result})", file=sys.stderr, flush=True)

    def on_subscribe(
        client: mqtt.Client,
        userdata: Any,
        mid: int,
        reason_code_list: list[Any],
        properties: Any,
    ) -> None:
        if any(reason_failed(code) for code in reason_code_list):
            print("The broker rejected the ping-topic subscription.", file=sys.stderr, flush=True)
            return
        subscribed.set()

    def on_disconnect(
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        subscribed.clear()
        connected.clear()
        disconnect_timestamp[0] = timestamp_now()
        if reason_failed(reason_code):
            print(f"MQTT disconnected: {reason_code}; reconnecting automatically.", file=sys.stderr, flush=True)

    def obtain_location() -> dict[str, Any]:
        failures: list[str] = []
        for provider in ("gps", "network"):
            try:
                completed = subprocess.run(
                    ["termux-location", "-p", provider, "-r", "once"],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=LOCATION_TIMEOUT_SECONDS,
                )
                data = json.loads(completed.stdout)
                latitude = float(data["latitude"])
                longitude = float(data["longitude"])
                if (
                    not math.isfinite(latitude)
                    or not math.isfinite(longitude)
                    or not -90 <= latitude <= 90
                    or not -180 <= longitude <= 180
                ):
                    raise ValueError("coordinates are outside valid ranges")
                accuracy_value = data.get("accuracy")
                accuracy = float(accuracy_value) if accuracy_value is not None else None
                if accuracy is not None and (not math.isfinite(accuracy) or accuracy < 0):
                    accuracy = None
                actual_provider = str(data.get("provider") or provider)
                coordinate_text = f"{latitude}, {longitude}"
                location = {
                    "coords": coordinate_text,
                    "maps_url": f"https://www.google.com/maps?q={latitude},{longitude}",
                    "accuracy": accuracy,
                    "provider": actual_provider,
                    "timestamp": timestamp_now(),
                }
                return location
            except subprocess.TimeoutExpired:
                failures.append(f"{provider} location request timed out")
            except subprocess.CalledProcessError as exc:
                details = (exc.stderr or exc.stdout or "").strip()
                if details:
                    details = " ".join(details.split())[:400]
                    failures.append(
                        f"{provider} location command failed (exit {exc.returncode}): {details}"
                    )
                else:
                    failures.append(
                        f"{provider} location command failed (exit {exc.returncode}; no error details)"
                    )
            except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                failures.append(f"{provider} location response was invalid ({exc})")
        raise RuntimeError("; ".join(failures))

    def process_ping(client: mqtt.Client) -> None:
        try:
            try:
                response = obtain_location()
                with state_lock:
                    offline_state["last_known"] = response
                    save_offline_state(offline_state)
            except RuntimeError as exc:
                response = {"error": str(exc), "timestamp": timestamp_now()}
            payload = json.dumps(response, separators=(",", ":"))
            info = client.publish(res_topic, payload, qos=1, retain=False)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                print(f"Could not publish location response (error {info.rc})", file=sys.stderr, flush=True)
        finally:
            worker_lock.release()

    def offline_monitor(client: mqtt.Client) -> None:
        pending = offline_state.get("pending")
        offline_started = isinstance(pending, dict)
        next_sample_at = time.monotonic()
        next_history_retry_at = 0.0
        connected.wait(timeout=10)

        while not stopping.is_set():
            if connected.is_set():
                if offline_started:
                    info = None
                    with state_lock:
                        pending = offline_state.get("pending")
                        if not isinstance(pending, dict):
                            offline_started = False
                        elif subscribed.is_set() and time.monotonic() >= next_history_retry_at:
                            history = {
                                "type": "offline_history",
                                "id": pending.get("id"),
                                "offline_since": pending.get("offline_since"),
                                "last_known_before_offline": pending.get("last_known_before_offline"),
                                "samples": pending.get("samples", []),
                            }
                            info = client.publish(
                                res_topic,
                                json.dumps(history, separators=(",", ":")),
                                qos=1,
                                retain=False,
                            )
                        else:
                            info = None
                    if info is not None and info.rc == mqtt.MQTT_ERR_SUCCESS:
                        try:
                            info.wait_for_publish(timeout=10)
                            if info.is_published():
                                next_history_retry_at = time.monotonic() + 60
                                print("Offline location history sent; awaiting parent acknowledgement.", flush=True)
                            else:
                                next_history_retry_at = time.monotonic() + 10
                        except (RuntimeError, ValueError, mqtt.MQTTException) as exc:
                            next_history_retry_at = time.monotonic() + 10
                            print(f"Could not confirm offline history delivery: {exc}", file=sys.stderr, flush=True)
                    elif info is not None:
                        next_history_retry_at = time.monotonic() + 10
                        print(f"Could not publish offline history (error {info.rc}).", file=sys.stderr, flush=True)
                stopping.wait(1)
                continue

            if not offline_started:
                since = disconnect_timestamp[0] or timestamp_now()
                try:
                    with state_lock:
                        offline_state["pending"] = {
                            "id": uuid.uuid4().hex,
                            "offline_since": since,
                            "last_known_before_offline": offline_state.get("last_known"),
                            "samples": [],
                        }
                        save_offline_state(offline_state)
                except RuntimeError as exc:
                    print(f"Could not initialize offline history: {exc}", file=sys.stderr, flush=True)
                    stopping.wait(5)
                    continue
                offline_started = True
                next_sample_at = time.monotonic()

            if time.monotonic() >= next_sample_at:
                try:
                    sample = obtain_location()
                    with state_lock:
                        pending = offline_state.get("pending")
                        if isinstance(pending, dict):
                            pending.setdefault("samples", []).append(sample)
                            save_offline_state(offline_state)
                    print(f"Saved offline location at {sample['timestamp']}.", flush=True)
                except RuntimeError as exc:
                    print(f"Could not save offline location: {exc}", file=sys.stderr, flush=True)
                next_sample_at = time.monotonic() + OFFLINE_SAMPLE_INTERVAL_SECONDS
            stopping.wait(1)

    def on_message(client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
        if message.topic == cmd_topic and message.payload.startswith(b"HISTORY_ACK:"):
            history_id = message.payload.partition(b":")[2].decode("ascii", errors="ignore")
            with state_lock:
                pending = offline_state.get("pending")
                if isinstance(pending, dict) and pending.get("id") == history_id:
                    samples = pending.get("samples", [])
                    if samples:
                        offline_state["last_known"] = samples[-1]
                    offline_state["pending"] = None
                    try:
                        save_offline_state(offline_state)
                        print("Parent acknowledged offline location history.", flush=True)
                    except RuntimeError as exc:
                        print(f"Could not save history acknowledgement: {exc}", file=sys.stderr, flush=True)
            return
        if message.topic != cmd_topic or message.payload.strip() != b"PING":
            return
        if not worker_lock.acquire(blocking=False):
            print("Ignoring an overlapping ping; a location request is already in progress.", flush=True)
            return
        threading.Thread(target=process_ping, args=(client,), daemon=True).start()

    client = make_client(
        config,
        on_connect=on_connect,
        on_disconnect=on_disconnect,
        on_subscribe=on_subscribe,
        on_message=on_message,
    )
    started = False
    lock_acquired = False
    try:
        try:
            subprocess.run([wake_lock], check=True, timeout=10, capture_output=True, text=True)
            lock_acquired = True
        except (OSError, subprocess.SubprocessError) as exc:
            raise RuntimeError(f"Could not acquire the Android wake lock: {exc}") from exc
        start_client(client, config)
        started = True
        threading.Thread(target=offline_monitor, args=(client,), daemon=True).start()
        print(
            "FamilyPing child is listening. During MQTT outages it saves a location "
            "immediately and every 30 minutes until reconnection.",
            flush=True,
        )
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping FamilyPing child.", flush=True)
    finally:
        stopping.set()
        if started:
            client.disconnect()
            client.loop_stop()
        wake_unlock = shutil.which("termux-wake-unlock") if lock_acquired else None
        if wake_unlock:
            try:
                subprocess.run([wake_unlock], check=True, timeout=10, capture_output=True, text=True)
            except (OSError, subprocess.SubprocessError) as exc:
                print(f"Could not release the Android wake lock: {exc}", file=sys.stderr)


def copy_to_clipboard(coords: str) -> None:
    if not (os.environ.get("PREFIX", "").startswith("/data/data/com.termux") or os.environ.get("TERMUX_VERSION")):
        return
    clipboard = shutil.which("termux-clipboard-set")
    if not clipboard:
        print("Could not copy coordinates: termux-clipboard-set is unavailable.", file=sys.stderr)
        return
    try:
        subprocess.run(
            [clipboard],
            input=coords,
            text=True,
            check=True,
            timeout=5,
            capture_output=True,
        )
        print("Coordinates copied to the Android clipboard.")
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Could not copy coordinates to the clipboard: {exc}", file=sys.stderr)


def run_parent(config: dict[str, Any], cmd_topic: str, res_topic: str) -> None:
    subscribed = threading.Event()
    connected = threading.Event()
    responses: queue.Queue[dict[str, Any]] = queue.Queue()

    def on_connect(
        client: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        if reason_failed(reason_code):
            print(f"MQTT connection refused: {reason_code}", file=sys.stderr, flush=True)
            return
        connected.set()
        result, _mid = client.subscribe(res_topic, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            print(f"Could not subscribe to response topic (error {result})", file=sys.stderr, flush=True)

    def on_subscribe(
        client: mqtt.Client,
        userdata: Any,
        mid: int,
        reason_code_list: list[Any],
        properties: Any,
    ) -> None:
        if any(reason_failed(code) for code in reason_code_list):
            print("The broker rejected the response-topic subscription.", file=sys.stderr, flush=True)
            return
        subscribed.set()

    def on_disconnect(
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        connected.clear()
        subscribed.clear()
        if reason_failed(reason_code):
            print(f"MQTT disconnected: {reason_code}; reconnecting automatically.", file=sys.stderr, flush=True)

    def on_message(client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
        if message.topic != res_topic:
            return
        try:
            response = json.loads(message.payload.decode("utf-8"))
            if isinstance(response, dict):
                if response.get("type") == "offline_history":
                    print(f"\nChild was offline since: {format_local_timestamp(response.get('offline_since'))}")
                    previous = response.get("last_known_before_offline")
                    if isinstance(previous, dict):
                        print(
                            "Last known before the outage: "
                            f"{previous.get('coords', 'unknown')} "
                            f"(recorded {format_local_timestamp(previous.get('timestamp'))})"
                        )
                    else:
                        print("No location had been recorded before the outage.")
                    samples = response.get("samples", [])
                    if isinstance(samples, list):
                        for sample in samples:
                            if isinstance(sample, dict):
                                print(
                                    f"Offline location: {sample.get('coords', 'unknown')} "
                                    f"(recorded {format_local_timestamp(sample.get('timestamp'))}; "
                                    f"{sample.get('accuracy', 'unknown')} m, "
                                    f"{sample.get('provider', 'unknown')})"
                                )
                                if sample.get("maps_url"):
                                    print(f"Google Maps: {sample['maps_url']}")
                    history_id = response.get("id")
                    if isinstance(history_id, str) and history_id:
                        info = client.publish(
                            cmd_topic,
                            f"HISTORY_ACK:{history_id}",
                            qos=1,
                            retain=False,
                        )
                        if info.rc != mqtt.MQTT_ERR_SUCCESS:
                            print(
                                f"Could not acknowledge offline history (error {info.rc}).",
                                file=sys.stderr,
                                flush=True,
                            )
                    print("Offline history received.", flush=True)
                    return
                responses.put(response)
        except (UnicodeDecodeError, json.JSONDecodeError):
            print("Received an invalid response from the child device.", file=sys.stderr, flush=True)

    client = make_client(
        config,
        on_connect=on_connect,
        on_disconnect=on_disconnect,
        on_subscribe=on_subscribe,
        on_message=on_message,
    )
    start_client(client, config)

    try:
        print("Connecting to MQTT broker…", flush=True)
        if not connected.wait(timeout=30):
            raise RuntimeError("Timed out connecting to the MQTT broker")
        if not subscribed.wait(timeout=30):
            raise RuntimeError("Timed out subscribing to the response topic")

        while True:
            while not responses.empty():
                try:
                    responses.get_nowait()
                except queue.Empty:
                    break
            info = client.publish(cmd_topic, "PING", qos=1, retain=False)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Could not publish ping (error {info.rc})")
            print("Ping sent; waiting for the child's location…", flush=True)

            spinner = "|/-\\"
            index = 0
            while True:
                try:
                    response = responses.get(timeout=0.15)
                    break
                except queue.Empty:
                    print(f"\rWaiting {spinner[index % len(spinner)]}", end="", flush=True)
                    index += 1
            print("\r" + (" " * 32) + "\r", end="", flush=True)

            if response.get("error"):
                print(f"Location request failed: {response['error']}")
            else:
                coords = response.get("coords")
                maps_url = response.get("maps_url")
                if not isinstance(coords, str) or not isinstance(maps_url, str):
                    print("Received an incomplete location response.", file=sys.stderr)
                else:
                    print(f"Coordinates: {coords}")
                    accuracy = response.get("accuracy")
                    accuracy_text = f"{accuracy} m" if accuracy is not None else "unknown"
                    print(f"Accuracy: {accuracy_text} | Provider: {response.get('provider', 'unknown')}")
                    print(f"Google Maps: {maps_url}")
                    copy_to_clipboard(coords)

            try:
                input("\nPress Enter to send another ping, or Ctrl+C to quit. ")
            except EOFError:
                break
    except KeyboardInterrupt:
        print("\nStopping FamilyPing parent.", flush=True)
    finally:
        client.disconnect()
        client.loop_stop()


def main() -> int:
    args = parse_args()
    try:
        config, created_pairing = resolve_config(args)
        if created_pairing:
            print("New pairing code (share privately with the consenting child):")
            print(config["pairing_code"])
            print(f"Config saved to {args.config}")
        namespace = topic_namespace(config["pairing_code"], config["secret"])
        root = f"familyping/{namespace}"
        if args.role == "child":
            run_child(config, f"{root}/cmd", f"{root}/res")
        else:
            run_parent(config, f"{root}/cmd", f"{root}/res")
    except (RuntimeError, mqtt.MQTTException) as exc:
        print(f"FamilyPing: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
