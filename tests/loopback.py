"""Run after cargo build --bins --examples. Uses only loopback and temporary identities."""
import argparse
import os
from pathlib import Path
import shutil
import socket
import subprocess as sp
import tempfile
import time

suffix = ".exe" if os.name == "nt" else ""


def listener():
    sock = socket.socket()
    sock.settimeout(5)
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    return sock


def test(root, build):
    cli = build / ("airload" + suffix)
    probe = build / "examples" / ("probe" + suffix)

    for name in ("server", "client", "unknown"):
        sp.run([cli, "--identity", name, "init"], cwd=root, check=True)
    server = sp.Popen([cli, "--identity", "server", "--peer", "client/cert.der",
                       "serve", "--bind", "127.0.0.1:0"], cwd=root, stderr=sp.PIPE, text=True)
    try:
        ready = server.stderr.readline()
        assert "listening on" in ready, ready
        addr = ready.split()[-1]

        def command(path=probe, identity="client", peer="server"):
            return [cli, "--identity", identity, "--peer", peer + "/cert.der",
                    "run", "--device", addr, path]

        def run(cmd):
            return sp.run(cmd, cwd=root, timeout=10, capture_output=True, text=True)

        for cmd in [command(identity="unknown"), command(peer="unknown")]:
            denied = run(cmd)
            assert denied.returncode != 0 and not denied.stdout, denied
        ok = run(command() + ["--", "literal $HOME"])
        assert ok.returncode == 0 and "literal $HOME" in ok.stdout, ok
        bundle = root / "bundle"
        bundle.mkdir()
        shutil.copy2(probe, bundle)
        (bundle / "asset.txt").write_text("asset delivered")
        failed = run(command(bundle) + ["--exec", probe.name, "--", "--asset", "--fail"])
        assert failed.returncode == 7 and "asset delivered" in failed.stdout, failed
        assert "failed intentionally" in failed.stderr, failed

        with listener() as echo, listener() as left, listener() as right:
            ports = [s.getsockname()[1] for s in (left, right)]
            target = echo.getsockname()[1]
            left.close()
            right.close()
            args = command()
            for direction, port in zip(("-L", "-R"), ports):
                args += [direction, f"tcp:{port}:127.0.0.1:{target}"]
            active = sp.Popen(args + ["--", "--wait"], cwd=root, stdout=sp.PIPE, text=True)
            try:
                assert "Hello" in active.stdout.readline()
                pid = int(active.stdout.readline().split("=")[1])
                assert run(command()).returncode != 0
                for port in ports:
                    with socket.create_connection(("127.0.0.1", port), timeout=5) as sender:
                        sender.sendall(b"ping")
                        sender.shutdown(socket.SHUT_WR)
                        with echo.accept()[0] as receiver:
                            receiver.settimeout(5)
                            assert receiver.makefile("rb").read() == b"ping"
                            receiver.sendall(b"pong")
                        assert sender.makefile("rb").read() == b"pong"
            finally:
                active.terminate()
                active.wait(timeout=5)
            if os.name == "posix":
                for _ in range(100):
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        break
                    time.sleep(.05)
                else:
                    raise AssertionError("child survived disconnect")
                assert run(command()).returncode == 0
    finally:
        server.terminate()
        server.wait(timeout=5)
        print(server.stderr.read())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true", help="test optimized binaries")
    profile = "release" if parser.parse_args().release else "debug"
    with tempfile.TemporaryDirectory() as work:
        test(Path(work), Path("target", profile).resolve())
    print("Loopback checks passed")
