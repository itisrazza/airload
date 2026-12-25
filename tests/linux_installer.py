"""Exercise the Linux installer and updating launcher without network or Steam."""

import hashlib
import os
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = "airload-linux-x86_64.tar.gz"

# Serves files from $RELEASE and fails when it is missing, as if offline.
CURL = """#!/usr/bin/env bash
set -eu
[[ -z ${LD_PRELOAD:-} ]] || exit 99
while [[ $# -gt 0 ]]; do
  case $1 in
    --output) output=$2; shift ;;
    https://*) url=$1 ;;
  esac
  shift
done
[[ -d $RELEASE ]] || exit 6
echo "$url" >> "$RELEASE/requests"
if [[ $url == */latest ]]; then
  printf '%s' "https://github.com/itisrazza/airload/releases/tag/$(cat "$RELEASE/tag")"
else
  cp "$RELEASE/${url##*/}" "$output"
fi
"""
ADD_TO_STEAM = '#!/bin/sh\necho "$1" >> "$HOME/steam-shortcuts"\n'


def write_executable(path: Path, content: str) -> None:
    path.write_text(content)
    path.chmod(0o755)


class LinuxInstaller(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        # A space and an ampersand catch unquoted or pattern-expanded paths.
        self.home = Path(temporary.name) / "deck & co"
        self.bin = self.home / "bin"
        self.release = self.home / "release"
        self.app = self.home / ".local/share/airload"
        self.bin.mkdir(parents=True)
        write_executable(self.bin / "curl", CURL)
        write_executable(self.bin / "steamos-add-to-steam", ADD_TO_STEAM)

    def package(self, version: str) -> Path:
        directory = self.home / f"package-{version}"
        directory.mkdir()
        write_executable(
            directory / "airload",
            f'#!/bin/sh\n[ "$1" = --version ] && echo "airload {version}" || echo "{version} $*"\n',
        )
        for name in ("install.sh", "airload-receiver", "airload.desktop"):
            shutil.copy(ROOT / "packaging/linux" / name, directory)
        shutil.copy(ROOT / "assets/mark.svg", directory / "airload.svg")
        return directory

    def publish(self, version: str, digest: str | None = None) -> None:
        self.release.mkdir()
        archive = self.release / PACKAGE
        with tarfile.open(archive, "w:gz") as tar:
            for path in self.package(version).iterdir():
                tar.add(path, path.name)
        digest = digest or hashlib.sha256(archive.read_bytes()).hexdigest()
        (self.release / "SHA256SUMS").write_text(f"{digest}  {PACKAGE}\n")
        (self.release / "tag").write_text(f"v{version}")

    def run_script(self, script: Path, **extra: str) -> subprocess.CompletedProcess[str]:
        env = {
            "HOME": str(self.home),
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "RELEASE": str(self.release),
            **extra,
        }
        return subprocess.run([script], env=env, capture_output=True, text=True, timeout=30)

    def install(self, version: str) -> None:
        result = self.run_script(self.package(version) / "install.sh")
        self.assertEqual(result.returncode, 0, result.stderr)

    def launch(self, **extra: str) -> subprocess.CompletedProcess[str]:
        result = self.run_script(self.app / "airload-receiver", **extra)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(list(self.app.glob("update.*")), [])
        return result

    def test_install_creates_one_steam_shortcut(self) -> None:
        self.install("0.1.0")
        self.install("0.2.0")
        shortcut = self.home / ".local/share/applications/airload.desktop"
        self.assertEqual((self.home / "steam-shortcuts").read_text(), f"{shortcut}\n")
        self.assertIn(f'Exec="{self.app}/airload-receiver"\n', shortcut.read_text())
        self.assertIn(f"Icon={self.app}/airload.svg\n", shortcut.read_text())
        self.assertEqual(self.launch().stdout, "0.2.0 gui --bind 0.0.0.0:4587\n")

    def test_install_without_steam_registration(self) -> None:
        write_executable(self.bin / "steamos-add-to-steam", "#!/bin/sh\nexit 1\n")
        result = self.run_script(self.package("0.1.0") / "install.sh")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("choose Add to Steam", result.stdout)

    def test_launcher_picks_the_newest_version(self) -> None:
        for installed, latest, expected in [
            ("0.1.0", "0.1.0", "0.1.0"),
            ("0.9.0", "0.10.0", "0.10.0"),
            ("0.3.0", "0.2.0", "0.3.0"),
            ("0.2.0-beta.1", "0.2.0", "0.2.0"),
            ("0.3.0-beta.1", "0.2.0", "0.3.0-beta.1"),
        ]:
            with self.subTest(installed=installed, latest=latest):
                self.install(installed)
                if installed == latest:
                    shutil.rmtree(self.home / f"package-{latest}")
                self.publish(latest)
                for _ in range(2):
                    result = self.launch(LD_PRELOAD="")
                    self.assertEqual(result.stdout, f"{expected} gui --bind 0.0.0.0:4587\n")
                downloads = (self.release / "requests").read_text().count(PACKAGE)
                self.assertEqual(downloads, int(expected != installed))
                shutil.rmtree(self.release)
                for path in self.home.glob("package-*"):
                    shutil.rmtree(path)

    def test_failed_updates_open_the_installed_version(self) -> None:
        self.install("0.1.0")
        for name, prepare in {
            "offline": lambda: None,
            "checksum mismatch": lambda: self.publish("0.2.0", digest="0" * 64),
            "unexpected tag": lambda: (self.release / "tag").write_text("releases"),
        }.items():
            with self.subTest(name):
                prepare()
                result = self.launch()
                self.assertEqual(result.stdout, "0.1.0 gui --bind 0.0.0.0:4587\n")
                self.assertIn("Update failed", result.stderr)


if __name__ == "__main__":
    unittest.main()
