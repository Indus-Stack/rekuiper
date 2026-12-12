"""Run locally against an installed rekuiperd. Requires Docker and paho-mqtt.

Example: python3 test/qualification/mqtt_delivery.py --binary target/debug/rekuiperd
Use --seconds 86400 with one broker for the endurance profile. Redirect JSONL
to private storage. Only containers created by this process are stopped.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import socketserver
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid

import paho.mqtt.client as mqtt

ROOT = Path(__file__).resolve().parents[2]
CERTS = ROOT / "crates/rekuiper-connectors/tests/tls_fixtures"
sys.path.insert(0, str(ROOT / "test/benchmark"))
from mqtt_startup import verified_row


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=90).strip()


def wait(check, label, seconds=40):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(.1)
    raise TimeoutError(label)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def broker(name, root, mtls):
    image = {"mosquitto": "eclipse-mosquitto:2.0.22", "emqx": "emqx/emqx:5.8.8"}[name]
    options = []
    port = free_port()
    tls = None
    if mtls:
        tls = free_port()
        while tls == port:
            tls = free_port()
        options += ["-p", f"127.0.0.1:{tls}:8883"]
        for file in ("ca1.crt", "server_localhost.crt", "server_localhost.key"):
            copied = root / file
            copied.write_bytes((CERTS / file).read_bytes())
            copied.chmod(0o644)
            options += ["-v", f"{copied}:/rk/{file}:ro"]
    if name == "mosquitto":
        cfg = root / "mosquitto.conf"
        cfg.write_text("listener 1883\nallow_anonymous true\npersistence true\n"
                       "persistence_location /mosquitto/data/\n")
        if mtls:
            with cfg.open("a") as f:
                f.write("listener 8883\ncafile /rk/ca1.crt\ncertfile /rk/server_localhost.crt\n"
                        "keyfile /rk/server_localhost.key\nrequire_certificate true\n")
        options += ["-v", f"{cfg}:/mosquitto/config/mosquitto.conf:ro"]
    else:
        options += ["-e", "EMQX_NODE__COOKIE=" + uuid.uuid4().hex,
                    "-e", "EMQX_ERLANG__MAX_PORTS=65536"]
        if mtls:
            prefix = "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__"
            for key, value in {"KEYFILE": "/rk/server_localhost.key",
                               "CERTFILE": "/rk/server_localhost.crt",
                               "CACERTFILE": "/rk/ca1.crt", "VERIFY": "verify_peer",
                               "FAIL_IF_NO_PEER_CERT": "true"}.items():
                options += ["-e", prefix + key + "=" + value]
    cid = docker("run", "-d", "--pull=never", "--cpus=2", "-p", f"127.0.0.1:{port}:1883",
                 *options, image)
    try:
        port = int(docker("port", cid, "1883/tcp").split(":")[-1])
        yield cid, port, tls
    finally:
        docker("rm", "-fv", cid)


def report(**fields):
    print(json.dumps(fields, sort_keys=True), flush=True)


def verify_denied(tls):
    # A client trusting the broker but lacking a client certificate must fail.
    context = ssl.create_default_context(cafile=str(CERTS / "ca1.crt"))
    with socket.create_connection(("127.0.0.1", tls), timeout=3) as sock:
        try:
            with context.wrap_socket(sock, server_hostname="127.0.0.1") as conn:
                conn.sendall(b"\x10\x10\x00\x04MQTT\x04\x02\x00\x0a\x00\x04anon")
                if conn.recv(4):
                    raise RuntimeError("broker admitted a client without mTLS")
        except ssl.SSLCertVerificationError:
            raise
        except (ssl.SSLError, ConnectionResetError):
            pass


@contextmanager
def output_gate(port, enabled):
    """Isolate the output path while producers and observers keep running."""
    blocked = threading.Event()
    if not enabled:
        yield port, blocked
        return

    class Relay(socketserver.BaseRequestHandler):
        def handle(self):
            if blocked.is_set():
                return
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=2) as remote:
                    peers = {remote: self.request, self.request: remote}
                    while not blocked.is_set():
                        for reader in select.select(list(peers), [], [], 0.05)[0]:
                            data = reader.recv(65536)
                            if not data:
                                return
                            peers[reader].sendall(data)
            except OSError:
                return

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Relay) as relay:
        relay.daemon_threads = True
        thread = threading.Thread(target=relay.serve_forever, daemon=True)
        thread.start()
        try:
            yield relay.server_address[1], blocked
        finally:
            blocked.set()
            relay.shutdown()
            thread.join()


def profile(args, name, clean, root, cid, port, tls, gate):
    api, http = free_port(), free_port()
    tag = uuid.uuid4().hex[:10]
    topic = f"rk/{tag}"
    url = f"tcp://127.0.0.1:{port}"
    rules = root / "rules.json"
    stream = ('CREATE STREAM s (seq bigint, pad string) WITH (TYPE="mqtt", FORMAT="JSON", '
              f'DATASOURCE="{topic}/in", SERVER="{url}", CLIENTID="{tag}-in", '
              f'CLEANSESSION="{str(clean).lower()}", QOS="1")')
    sink = {"server": url, "clientId": tag+"-out", "cleanSession": clean,
            "topic": topic+"/out", "qos": 1 if clean else 2, "confirmTimeoutMs": 5000,
            "sendSingle": True, "enableCache": True, "memoryCacheThreshold": 16,
            "maxDiskCache": 64, "bufferPageSize": 8, "maxCacheBytes": 65536,
            "maxCacheAgeMs": 30000, "cacheFullPolicy": "dropOldest"}
    output_port, blocked = gate
    if args.pressure:
        sink.update(server=f"tcp://127.0.0.1:{output_port}", memoryCacheThreshold=2,
                    maxDiskCache=8, bufferPageSize=2, maxCacheBytes=8192,
                    cacheFullPolicy="dropNewest", resendPriority=1, resendInterval=5)
    if tls:
        sink.update(server=f"ssl://127.0.0.1:{output_port}",
                    certificationPath=str(CERTS / "client.crt"),
                    privateKeyPath=str(CERTS / "client.key"))
    rules.write_text(json.dumps({"streams": {"s": stream}, "rules": {"r": {
        "id": "r", "sql": "SELECT * FROM s", "actions": [{"mqtt": sink}]}}}))
    etc = root / "etc"
    etc.mkdir(exist_ok=True)
    (etc / "kuiper.yaml").write_text(
        f"basic:\n  restIp: 127.0.0.1\n  restPort: {api}\n  httpServerIp: 127.0.0.1\n"
        f"  httpServerPort: {http}\n  prometheus: false\n  fileLog: false\n")
    env = {**os.environ, "RUST_LOG": "warn"}
    if tls:
        env["SSL_CERT_FILE"] = str(CERTS / "ca1.crt")
    command = [args.binary, "--etc", etc, "--declarative", rules]
    window = [0, -1]
    received = Counter()
    bad = []
    subscribed = threading.Event()
    observer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=tag+"-probe")
    observer.reconnect_delay_set(1, 2)
    observer.on_connect = lambda client, *_: client.subscribe(topic+"/out", qos=1)
    def subscription(_, __, ___, reasons, properties):
        if not reasons or any(code.is_failure for code in reasons):
            bad.append("observer subscription rejected")
            return
        subscribed.set()

    observer.on_subscribe = subscription
    observer.on_disconnect = lambda *_: subscribed.clear()

    def on_message(_, __, message):
        obj = verified_row(message.payload, {}, window[0], window[1])
        if obj is None:
            bad.append("unmatched")
            return
        i = obj["seq"]
        if obj["pad"] != "x" * (1 + i % 1000):
            bad.append(i)
        received[i] += 1
    observer.on_message = on_message

    def rule_status():
        with urllib.request.urlopen(f"http://127.0.0.1:{api}/rules/r/status", timeout=2) as r:
            return json.load(r)

    def status():
        return rule_status()["delivery"]

    def ready():
        if proc.poll() is not None:
            raise RuntimeError(f"daemon stopped ({proc.returncode})")
        state = status()
        return state["inputSubscribed"] and state["outputReady"] and subscribed.is_set()

    def publish(data):
        sent = observer.publish(topic+"/in", data, qos=1)
        sent.wait_for_publish(timeout=5)
        if not sent.is_published():
            raise TimeoutError("input publish not acknowledged")

    def send_batch(start):
        window[:] = [start, start + args.count - 1]
        publish(b"{malformed")
        for seq in range(start, start + args.count):
            data = json.dumps({"seq": seq, "pad": "x" * (1 + seq % 1000)})
            publish(data)
        wait(lambda: all(received[i] for i in range(start,start+args.count)), "missing sequence", 30)
        wait(lambda: status()["destinations"][0]["queued"] == 0, "backlog")
        if bad or any(n != 1 for n in received.values()) or len(received) != args.count:
            raise RuntimeError(f"incorrect payloads or duplicate output: {len(bad)}, {sum(received.values())}")
        received.clear()

    def pressure(start):
        # Ten records fit in RAM + disk. Further admissions must be rejected.
        window[:] = [start, start + 29]
        blocked.set()
        wait(lambda: status()["outputReady"] is False, "output still ready")
        for i in range(start, start + 30):
            data = json.dumps({"seq": i, "pad": "x" * (1 + i % 1000)})
            publish(data)
        dest = lambda: status()["destinations"][0]
        wait(lambda: dest()["overflow"] == 20, "unexpected overflow count", 12)
        full = dest()
        if (full["queued"] != 10 or not 0 < full["queue_bytes"] <= 8192
                or received or not status()["inputSubscribed"]):
            raise RuntimeError(f"invalid queue or readiness: {full}")
        report(broker=name, clean=clean, stage="full", state=full)
        blocked.clear()
        wait(ready, "isolated output recovery")
        wait(lambda: dest()["replayed"] == 10 and len(received) == 10, "replay", 20)
        after = dest()
        if (received != Counter(range(start, start+10)) or bad
                or after["queued"] or after["queue_bytes"]):
            raise RuntimeError(f"replay mismatch: {after}, {received}")
        received.clear()
        report(broker=name, clean=clean, stage="replayed", state=after, verified=10, duplicate=0)

    def start():
        return subprocess.Popen(command, cwd=root, env=env, stdout=log, stderr=log)

    def stop():
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    with (root / "server.log").open("w") as log:
        if args.cold:
            docker("stop", "-t", "10", cid)
        proc = start()
        try:
            if args.cold:
                wait(lambda: status()["outputReady"] is False and status()["inputSubscribed"] is False,
                     "missing destination reported ready")
                docker("start", cid)
            observer.connect_async("127.0.0.1",port)
            observer.loop_start()
            wait(ready, "route startup", 60)
            if tls:
                verify_denied(tls)
                report(broker=name, clean=clean, stage="client_certificate_required")
            start_time = time.monotonic()
            n = 0
            for stage in ("steady", "broker_restart", "process_restart"):
                if stage == "broker_restart":
                    docker("stop", "-t", "10", cid)
                    wait(lambda: not status()["outputReady"] and not status()["inputSubscribed"],
                         "disconnect not observed", 15)
                    docker("start", cid)
                    assert int(docker("port", cid, "1883/tcp").split(":")[-1]) == port
                    wait(ready, "broker recovery", 75)
                if stage == "process_restart":
                    proc.kill()
                    proc.wait()
                    proc = start()
                    wait(ready, "process recovery")
                send_batch(n)
                n += args.count
                report(broker=name, clean=clean, stage=stage, verified=n, duplicate=0,
                       state=status(), elapsed=time.monotonic()-start_time)
            rejected = 0
            if args.pressure:
                pressure(n)
                n += 30
                rejected = 20
            end = time.monotonic()+args.seconds
            tick = 0
            while time.monotonic() < end:
                send_batch(n)
                n += args.count
                if time.monotonic() >= tick:
                    rss = next(x for x in Path(f"/proc/{proc.pid}/status").read_text().splitlines()
                               if x.startswith("VmRSS:"))
                    report(broker=name, clean=clean, stage="endurance", verified=n - rejected, rejected=rejected,
                           elapsed=time.monotonic()-start_time, rss=rss, state=status())
                    tick = time.monotonic()+60
                time.sleep(1)
            report(broker=name, clean=clean, stage="complete", verified=n - rejected,
                   rejected=rejected, duplicate=0, mtls=bool(tls))
        except Exception as error:
            try:
                snapshot = rule_status()
            except (OSError, ValueError):
                snapshot = None
            report(broker=name, clean=clean, failure=str(error), rule=snapshot,
                   observer_subscribed=subscribed.is_set(), invalid=len(bad), window=window,
                   unique=len(received), duplicates=sum(received.values())-len(received))
            log.flush()
            print((root / "server.log").read_text()[-1800:], file=sys.stderr)
            raise
        finally:
            observer.disconnect()
            observer.loop_stop()
            if proc.poll() is None:
                stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary",type=Path,required=True)
    parser.add_argument("--broker",choices=["mosquitto","emqx","both"],default="both")
    parser.add_argument("--session",choices=["both","clean","persistent"],default="both")
    parser.add_argument("--seconds",type=int,default=0)
    parser.add_argument("--count",type=int,default=40)
    parser.add_argument("--pressure", action="store_true", help="fill the cache during isolated output loss")
    parser.add_argument("--mtls", action="store_true", help="require mTLS on the output listener")
    parser.add_argument("--cold", action="store_true", help="boot while the broker is unavailable")
    args=parser.parse_args()
    args.binary=args.binary.resolve(strict=True)
    if args.count < 1 or args.seconds < 0:
        parser.error("count must be positive and seconds non-negative")
    if args.pressure and args.count != 40:
        parser.error("pressure uses the default count of 40 to keep fixture payloads within quota")
    for name in ("mosquitto","emqx") if args.broker=="both" else [args.broker]:
        with tempfile.TemporaryDirectory() as temp, broker(name,Path(temp),args.mtls) as (cid,port,tls):
            for clean in [True,False] if args.session=="both" else [args.session=="clean"]:
                with tempfile.TemporaryDirectory() as root:
                    with output_gate(tls or port, args.pressure) as gate:
                        profile(args,name,clean,Path(root),cid,port,tls,gate)


if __name__ == "__main__":
    main()
