"""Cold-start timing for the December W1 MQTT route. Run on Linux with Docker."""
import argparse
from contextlib import contextmanager, ExitStack
from datetime import datetime
import json
from pathlib import Path
import shlex
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid


def docker(*args):
    proc = subprocess.run(["docker", *args], text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT)
    if proc.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {proc.stdout.strip()}")
    return proc.stdout.strip()


@contextmanager
def container(image, options, command):
    name = "rk-startup-" + uuid.uuid4().hex
    docker("create", "--name", name, "--network", "host", *options, image, *command)
    try:
        yield name
    finally:
        docker("rm", "-fv", name)


def engine_worker(args, tmp):
    address = args.address
    url = f"tcp://{address}:{args.port}"
    options = []
    if args.engine == "vector":
        cfg = tmp / "vector.toml"
        cfg.write_text(f'''[sources.input]
type = "mqtt"
host = "{address}"
port = {args.port}
topic = "bench/in/#"
client_id = "bench-source"
decoding.codec = "json"
[sinks.output]
type = "mqtt"
inputs = ["input"]
host = "{address}"
port = {args.port}
topic = "bench/out"
client_id = "bench-sink"
quality_of_service = "atmostonce"
encoding.codec = "json"
''')
        command = ["--config", "/tmp/vector.toml"]
    else:
        cfg = tmp / "rules.json"
        sql = ('CREATE STREAM s (dev bigint, seq bigint, ts bigint, temp float, pad string) '
               'WITH (TYPE="mqtt", FORMAT="JSON", DATASOURCE="bench/in/#", '
               f'SERVER="{url}", CLIENTID="bench-source", QOS="0")')
        sink = {"server": url, "clientId": "bench-sink", "topic": "bench/out", "qos": 0,
                "sendSingle": True}
        cfg.write_text(json.dumps({"streams": {"s": sql}, "rules": {"r1": {
            "id": "r1", "sql": "SELECT * FROM s", "actions": [{"mqtt": sink}]}}}))
        command = ["--etc", "/kuiper/etc", "--declarative", "/tmp/rules.json"]
        for prefix in ("KUIPER", "REKUIPER"):
            for k, v in (("RESTIP", "127.0.0.1"), ("HTTPSERVERIP", "127.0.0.1"),
                         ("RESTPORT", "31981"), ("HTTPSERVERPORT", "31982")):
                options += ["-e", f"{prefix}__BASIC__{k}={v}"]
    if args.engine_cpus:
        options += ["--cpuset-cpus", args.engine_cpus]
    options += ["-v", f"{cfg}:/tmp/{cfg.name}:ro"]
    with container(args.image, options, command) as sut:
        print("READY", docker("inspect", "--format", "{{.Image}}", sut), flush=True)
        if sys.stdin.readline().strip() == "START":
            docker("start", sut)
            sys.stdin.readline()  # Keep the route alive until the observer finishes.


def timestamp(line):
    return datetime.fromisoformat(line.split()[0].replace("Z", "+00:00")).timestamp()


def verified_row(raw, expected, low, high):
    """Accept only a matching row from the current probe range."""
    row = json.loads(raw)
    if isinstance(row, list) and len(row) == 1:
        row = row[0]
    if (isinstance(row, dict) and type(row.get("seq")) is int and low <= row["seq"] <= high
            and all(row.get(k) == v for k, v in expected.items())):
        return row
    return None


def observe(args, broker):
    import paho.mqtt.client as mqtt

    subscribed = threading.Event()
    received = threading.Event()
    nonce = uuid.uuid4().hex
    payload = {"dev": 1, "ts": 1, "temp": 1.5, "pad": nonce.ljust(120, "x")}
    seq = 0
    first = []
    options = ({"callback_api_version": mqtt.CallbackAPIVersion.VERSION2}
               if hasattr(mqtt, "CallbackAPIVersion") else {})
    client = mqtt.Client(client_id="bench-observer", **options)
    client.on_connect = lambda c, *_: c.subscribe("bench/out")
    client.on_subscribe = lambda *_: subscribed.set()

    def output(_, __, message):
        arrived = time.time()
        if not first and verified_row(message.payload, payload, 1, seq) is not None:
            first.append(arrived)
            received.set()

    client.on_message = output
    client.connect(args.address, args.port)
    client.loop_start()
    try:
        if not subscribed.wait(5):
            raise TimeoutError("output observer subscription")
        # Both timed endpoints and the broker log use the broker host's clock.
        start = time.time()
        print("START", flush=True)
        deadline = time.monotonic() + 20
        while not received.is_set():
            if time.monotonic() >= deadline:
                raise TimeoutError("first verified output")
            seq += 1
            client.publish("bench/in/1", json.dumps(dict(payload, seq=seq)))
            received.wait(0.005)
    finally:
        client.disconnect()
        client.loop_stop()
    logs = docker("logs", "--timestamps", broker).splitlines()
    ack = timestamp(next(line for line in logs if "Sending SUBACK to bench-source" in line))
    sink = timestamp(next(line for line in logs if " as bench-sink " in line))
    if not start <= ack <= first[0]:
        raise RuntimeError("inconsistent broker and observer timestamps")
    return {"measurement": "configured_launch_to_suback_and_verified_output",
            "start_to_deployed_s": ack - start, "start_to_first_result_s": first[0] - start,
            "ready_to_output_ms": 1000 * (first[0] - ack), "sink_minus_ready_ms": 1000 * (sink - ack)}


def broker_worker(args, tmp):
    cfg = tmp / "mosquitto.conf"
    cfg.write_text(f"listener {args.port} {args.address}\nallow_anonymous true\npersistence false\n"
                   "max_queued_messages 1000000\nmax_inflight_messages 1000\nlog_dest stderr\nlog_type all\n")
    options = ["-v", f"{cfg}:/mosquitto/config/mosquitto.conf:ro"]
    if args.broker_cpus:
        options += ["--cpuset-cpus", args.broker_cpus]
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((args.address, args.port))
    with container(args.broker_image, options, []) as broker:
        docker("start", broker)
        deadline = time.monotonic() + 8
        while True:
            try:
                with socket.create_connection((args.address, args.port), timeout=0.5):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.02)
        result = observe(args, broker)
        result["broker_image_id"] = docker("inspect", "--format", "{{.Image}}", broker)
        print(json.dumps(result), flush=True)


def timing_summary(case_dir):
    """Render the newest measurement, including results saved by older suites."""
    case_dir = Path(case_dir)
    files = [p for p in (case_dir / "startup.json", case_dir / "provisioning.json") if p.is_file()]
    if not files:
        return "—"
    path = max(files, key=lambda p: p.stat().st_mtime_ns)
    data = json.loads(path.read_text())
    if path.name == "provisioning.json":
        return f"setup / probe complete: {data['setup_command_s']:.3f} / {data['setup_and_probe_s']:.3f} s"
    label = "ready / verified output" if data.get("measurement") else "legacy setup / probe complete"
    return f"{label}: {data['start_to_deployed_s']:.3f} / {data['start_to_first_result_s']:.3f} s"


def worker(stack, args, role, host):
    cmd = [sys.executable, str(Path(__file__).resolve()), *sys.argv[1:], "--worker", role]
    if host:
        cmd = ["ssh", "-o", "BatchMode=yes", host, shlex.join(cmd)]
    proc = stack.enter_context(subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                                text=True, bufsize=1))
    stack.callback(proc.stdin.close)
    return proc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=["rekuiper", "vector"])
    parser.add_argument("--image", required=True, help="preloaded engine image")
    parser.add_argument("--broker-image", default="eclipse-mosquitto:2.0.22")
    parser.add_argument("--engine-host", help="SSH host; default local")
    parser.add_argument("--broker-host", help="SSH host; default local")
    parser.add_argument("--address", default="127.0.0.1", help="broker bind and advertised IP")
    parser.add_argument("--port", type=int, default=31983)
    parser.add_argument("--engine-cpus")
    parser.add_argument("--broker-cpus")
    parser.add_argument("--worker", choices=["engine", "broker"], help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        with tempfile.TemporaryDirectory() as tmp:
            (engine_worker if args.worker == "engine" else broker_worker)(args, Path(tmp))
        return
    with ExitStack() as stack:
        engine = worker(stack, args, "engine", args.engine_host)
        ready = engine.stdout.readline().split()
        if len(ready) != 2 or ready[0] != "READY":
            raise RuntimeError("engine container setup failed")
        broker = worker(stack, args, "broker", args.broker_host)
        if broker.stdout.readline().strip() != "START":
            raise RuntimeError("broker or observer setup failed")
        engine.stdin.write("START\n")
        engine.stdin.flush()
        result = broker.stdout.readline()
        if broker.wait() or not result:
            raise RuntimeError("startup probe failed")
        engine.stdin.write("DONE\n")
        engine.stdin.flush()
        if engine.wait():
            raise RuntimeError("engine start or cleanup failed")
        record = json.loads(result)
        record["engine_image_id"] = ready[1]
        print(json.dumps(record))


if __name__ == "__main__":
    main()
