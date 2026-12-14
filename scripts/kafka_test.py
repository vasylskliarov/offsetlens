#!/usr/bin/env python3
"""Run an isolated KRaft broker and a synthetic incident. No external cluster option."""
import hashlib
import os
from pathlib import Path
import queue
import threading
import socket
import subprocess as sp
import sys
import tempfile
import time

ARCHIVE = "kafka_2.13-3.9.1.tgz"
SHA512 = ("1ea204ba73411737a275429ca976d440f007ff0957b90b19be41dc5a4bae5261"
          "7267769be9f0b5791714d0b3c4c760605bd426faea39edd90763585523fa2cfe")
BINARY = Path(sys.argv[1]).resolve()
GROUP = "order-worker"


def distribution(work):
    archive = work / ARCHIVE
    if "KAFKA_TGZ" in os.environ:
        archive = Path(os.environ["KAFKA_TGZ"]).resolve()
    else:
        sp.run(["curl", "-fsSL", "--retry", "3", "-o", archive,
                "https://archive.apache.org/dist/kafka/3.9.1/" + ARCHIVE], check=True)
    digest = hashlib.sha512()
    with archive.open("rb") as data:
        for chunk in iter(lambda: data.read(1 << 20), b""):
            digest.update(chunk)
    if digest.hexdigest() != SHA512:
        raise RuntimeError("Kafka 3.9.1 archive checksum mismatch")
    sp.run(["tar", "-xzf", archive, "-C", work], check=True)
    return work / ARCHIVE[:-4]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(15)
        except sp.TimeoutExpired:
            process.kill()
            process.wait()


def available_ports():
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        return a.getsockname()[1], b.getsockname()[1]


def run(work):
    home = distribution(work)
    port, controller = available_ports()
    broker = f"127.0.0.1:{port}"
    config = work / "broker.properties"
    config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://{broker},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://{broker}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={work.as_posix()}/logs
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
auto.create.topics.enable=false
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=true
""")

    classpath = os.pathsep.join([str(work), str(home / "libs" / "*")])
    # The .bat wrappers expand the entire classpath and can exceed the cmd.exe limit.
    classes = {"storage": "kafka.tools.StorageTool", "acls": "kafka.admin.AclCommand",
               "consumer-groups": "org.apache.kafka.tools.consumer.group.ConsumerGroupCommand"}
    java = ["java", "-cp", classpath, "-Dfile.encoding=UTF-8"]

    def tool(name, *args):
        cmd = [*java, classes[name]] if os.name == "nt" else [home / "bin" / f"kafka-{name}.sh"]
        return sp.check_output([*cmd, *args],
                               encoding="utf-8", timeout=60).strip()

    tool("storage", "format", "-t", tool("storage", "random-uuid"), "-c", config)
    sp.run(["javac", "-cp", classpath, "-d", work,
            Path(__file__).with_name("Incident.java")], check=True)
    live = [BINARY, "live", "--brokers", broker, "--text", "--group"]

    def describe():
        output = tool("consumer-groups", "--bootstrap-server", broker, "--describe", "--group", GROUP)
        return {int(p[2]): tuple(map(int, p[3:6])) for p in map(str.split, output.splitlines())
                if p[:2] == [GROUP, "orders"]}

    def observe(count=1):
        return sp.check_output([*live, GROUP, "--samples", str(count), "--interval-ms", "150"],
                               encoding="utf-8", timeout=15)

    def failure(group, expected):
        p = sp.run([*live, group, "--timeout-ms", "4000"], capture_output=True, encoding="utf-8", timeout=8)
        assert p.returncode == 1 and expected in p.stderr, (p.returncode, p.stderr)
        print("Expected failure:", p.stderr.strip())

    def incident(fixture):
        events = queue.Queue()

        def read_events():
            for line in fixture.stdout:
                events.put(line.decode("ascii").strip())
            events.put(None)

        # Windows select() can only wait on sockets, not subprocess pipes.
        threading.Thread(target=read_events, daemon=True).start()

        def checkpoint(name):
            result = events.get(timeout=60)
            assert result == name, (name, result)

        def advance():
            fixture.stdin.write(b"\n")
            fixture.stdin.flush()

        def transition(state):
            with sp.Popen([*live, GROUP, "--samples", "3", "--interval-ms", "1100"],
                          encoding="utf-8", stdout=sp.PIPE) as monitor:
                assert "OffsetLens" in monitor.stdout.readline()
                advance()
                checkpoint(state)
                report = monitor.stdout.read()
                assert monitor.wait(timeout=10) == 0
                return report

        checkpoint("baseline")
        growth = transition("stalled")
        assert "orders/7 accounts for 100% of measured positive growth" in growth, growth
        before = describe()
        frozen = observe(3)
        after = describe()
        rows = [line.split("\t") for line in frozen.splitlines() if line.startswith("orders/") and "\t" in line]
        assert len(rows) == 24, frozen
        assert before == after and len(before) == 8 and before[7] == (0, 100, 100), (before, after)
        for row in rows:
            assert tuple(map(int, row[1:4])) == before[int(row[0].split("/")[1])], row
        print("Matched kafka-consumer-groups --describe before and after 3 reads:", before)
        if "--pause" in sys.argv:
            input(f"Frozen. Try: {BINARY} live --brokers {broker} --group {GROUP}\nEnter to resume. ")
        recovery = transition("drained")
        assert "orders/7 is draining" in recovery and "orders/7\t100\t100\t0\t-" in recovery, recovery
        advance()
        checkpoint("uncommitted")
        assert "orders/8\t—\t0\t—\tno commit" in observe()
        advance()
        assert fixture.wait(15) == 0
        print("Verified growth, recovery and missing commit")
        failure("absent", "group not found")
        tool("acls", "--bootstrap-server", broker, "--add", "--deny-principal", "User:ANONYMOUS",
             "--operation", "Describe", "--group", "denied")
        failure("denied", "group authorization failed")

    log = work / "server.log"
    with log.open("w") as out:
        log_config = (home / "config/log4j.properties").as_uri()
        server = sp.Popen([*java, "-Xmx512m", "-Dlog4j.configuration=" + log_config,
                           "-Dkafka.logs.dir=" + str(work / "diagnostics"), "kafka.Kafka", config],
                          stdout=out, stderr=sp.STDOUT)
        try:
            for _ in range(240):
                if server.poll() is not None:
                    raise RuntimeError("Kafka stopped")
                if "Kafka Server started" in log.read_text(encoding="utf-8", errors="replace"):
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError("Kafka startup timeout")
            fixture = sp.Popen([*java, "Incident", str(port)], stdin=sp.PIPE, stdout=sp.PIPE)
            try:
                incident(fixture)
                # Lose the broker after a successful read. No old rate should survive.
                with sp.Popen([*live, GROUP, "--samples", "20", "--interval-ms", "500"],
                              stdout=sp.PIPE, stderr=sp.PIPE, encoding="utf-8") as watcher:
                    assert "OffsetLens" in watcher.stdout.readline()
                    stop(server)
                    output, error = watcher.communicate(timeout=15)
                    assert watcher.returncode == 1 and "STALE" in output and error, (output, error)
                    stale = output.split("STALE", 1)[1]
                    assert "\tstale\t" in stale and "growth" not in stale, stale
                    print("Verified stale values after broker shutdown")
            finally:
                stop(fixture)
        except Exception:
            print(log.read_text(encoding="utf-8", errors="replace")[-2400:])
            raise
        finally:
            stop(server)
    failure(GROUP, "broker unavailable")


with tempfile.TemporaryDirectory(prefix="offsetlens-") as tmp:
    run(Path(tmp).resolve())
