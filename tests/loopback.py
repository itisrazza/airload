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

    def run(cmd, input=None):
        return sp.run(cmd, cwd=root, timeout=10, capture_output=True, text=True, input=input)

    def start_server(bind="127.0.0.1:0", paired=False):
        proc = sp.Popen([cli, "--identity", "server", "serve", "--bind", bind],
                        cwd=root, stderr=sp.PIPE, text=True)
        ready = proc.stderr.readline()
        assert "Airload listening on" in ready, ready
        addr = ready.split()[-1]
        pin_line = proc.stderr.readline()
        if paired:
            assert pin_line.strip() == "Paired", pin_line
            return proc, addr, None
        assert pin_line.startswith("Pairing PIN: "), pin_line
        pin = pin_line.split(":", 1)[1].strip()
        assert len(pin) == 8 and pin.isdigit(), pin_line
        return proc, addr, pin

    def stop_server(proc):
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=5)
        proc.stderr.close()

    for name in ("server", "client", "unknown"):
        sp.run([cli, "--identity", name, "init"], cwd=root, check=True, timeout=10)

    # A failed PIN consumes the server's only pairing attempt. Restarting restores it.
    server, addr, pin = start_server()
    try:
        wrong_pin = "00000000" if pin != "00000000" else "00000001"
        denied = run([cli, "--identity", "client", "run", "--device", addr, probe], input=wrong_pin + "\n")
        assert denied.returncode != 0, denied
        client_dir = root / "client"
        assert not (root / "server" / "trusted-client.der").exists()
        assert not list(client_dir.glob("receiver-*.der")), list(client_dir.iterdir())
        still_locked = run([cli, "--identity", "client", "run", "--device", addr, probe], input=pin + "\n")
        assert still_locked.returncode != 0, still_locked
    finally:
        stop_server(server)

    server, addr, pin = start_server()
    try:
        def command(identity="client", path=probe):
            return [cli, "--identity", identity, "run", "--device", addr, path]

        # Integrations must never consume the pairing attempt or wait for a PIN.
        denied = run(command() + ["--non-interactive"], input=pin + "\n")
        assert denied.returncode != 0 and "airload pair" in denied.stderr, denied
        paired = run(command(), input=pin + "\n")
        assert paired.returncode == 0, paired
        assert list((root / "server").glob("trusted-client.der")), list((root / "server").iterdir())
        receiver_files = list((root / "client").glob("receiver-*.der"))
        assert len(receiver_files) == 1, receiver_files
        ok = run(command() + ["--", "literal $HOME"])
        assert ok.returncode == 0 and "literal $HOME" in ok.stdout, ok

        unknown = run(command(identity="unknown"), input=pin + "\n")
        assert unknown.returncode != 0, unknown
        # Even knowing the public receiver certificate cannot authorize a client.
        unknown_pin = root / "unknown" / receiver_files[0].name
        shutil.copyfile(receiver_files[0], unknown_pin)
        untrusted = run(command(identity="unknown"))
        assert untrusted.returncode != 0 and not untrusted.stdout, untrusted

        # A saved receiver certificate mismatch must fail TLS without replacing trust.
        receiver = receiver_files[0]
        saved = receiver.read_bytes()
        other = (root / "unknown" / "cert.der").read_bytes()
        receiver.write_bytes(other)
        try:
            mismatch = run(command())
            assert mismatch.returncode != 0 and not mismatch.stdout, mismatch
            assert receiver.read_bytes() == other
        finally:
            receiver.write_bytes(saved)
        assert receiver.read_bytes() == saved

        bundle = root / "bundle"
        bundle.mkdir()
        shutil.copy2(probe, bundle)
        (bundle / "asset.txt").write_text("asset delivered")
        failed = run(command(path=bundle) + ["--exec", probe.name, "--", "--asset", "--fail"])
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
                        with echo.accept()[0] as remote:
                            remote.settimeout(5)
                            assert remote.makefile("rb").read() == b"ping"
                            remote.sendall(b"pong")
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

        # v0.2.0 shipped the flag as --editor, so keep that name working.
        for flag, signal in (("--non-interactive", b"\x01"), ("--editor", b"")):
            # Windows terminates the client above without closing its connection, so
            # the receiver stays busy until the 15 second idle timeout.
            deadline = time.monotonic() + 30
            while (ready := run(command())).returncode != 0:
                assert "busy" in ready.stderr and time.monotonic() < deadline, ready
                time.sleep(.5)
            with sp.Popen(command() + [flag, "--", "--wait"], cwd=root,
                          stdin=sp.PIPE, stdout=sp.PIPE) as editor:
                try:
                    assert b"Hello" in editor.stdout.readline()
                    editor.stdin.write(signal)
                    editor.stdin.close()
                    assert editor.wait(timeout=5) == 130
                finally:
                    if editor.poll() is None:
                        editor.kill()

        # Server-side trust persists across a restart; the client no longer needs a PIN.
        stop_server(server)
        server = None
        server, addr, _ = start_server(addr, paired=True)
        ok = run([cli, "--identity", "client", "run", "--device", addr, probe])
        assert ok.returncode == 0, ok

        # Forget each side's record, then verify that local trust was removed.
        forgotten_client = run([cli, "--identity", "client", "forget", "--device", addr])
        assert forgotten_client.returncode == 0, forgotten_client
        assert not list((root / "client").glob("receiver-*.der")), list((root / "client").iterdir())
        stop_server(server)
        server = None
        forgotten_server = run([cli, "--identity", "server", "forget", "--client"])
        assert forgotten_server.returncode == 0, forgotten_server
        assert not (root / "server" / "trusted-client.der").exists()

        # Explicit pairing stores both public certificates without deploying.
        server, addr, new_pin = start_server(addr)
        pair_cmd = [cli, "--identity", "client", "pair", "--device", addr]
        paired = run(pair_cmd, input=new_pin + "\n")
        assert paired.returncode == 0 and not paired.stdout, paired
        assert receiver.read_bytes() == (root / "server" / "cert.der").read_bytes()
        assert (root / "server" / "trusted-client.der").read_bytes() == (root / "client" / "cert.der").read_bytes()
        assert run(pair_cmd, input=new_pin + "\n").returncode != 0
        assert run(command()).returncode == 0
    finally:
        if server is not None:
            stop_server(server)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true", help="test optimized binaries")
    profile = "release" if parser.parse_args().release else "debug"
    with tempfile.TemporaryDirectory() as work:
        test(Path(work), Path("target", profile).resolve())
    print("Loopback checks passed")
