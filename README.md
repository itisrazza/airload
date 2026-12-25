# Airload

Send a native build to a trusted machine, run it and stream its output back to your terminal. One Rust binary provides both the client and the foreground receiver.

## Graphical receiver

Run `cargo run --locked -- gui` to open the native receiver. Alternatively on macOS, run `scripts/macos-app.sh` and open `target/release/Airload.app` in Finder. The script builds a local ad-hoc signed release app.

The default listener is local to this computer. In another terminal, try

```sh
cargo build --locked --example probe
target/debug/airload run target/debug/examples/probe -- --wait
```

The window shows transfer progress, the connected address, the app name and recent activity. **Stop app** or Escape cancels the active deployment and leaves the receiver available. The client reports that the peer closed the connection. **Pause receiver** closes the listener. Close the window to quit.

The receiver waits on **Ready to receive** until a sender connects. Check the sender IP, then either enter the eight-digit PIN on the sender or choose **Trust** on the receiver. Either one completes pairing. The PIN expires after two minutes and accepts digits with or without the hyphen. Failed requests return to the ready screen.

**Ban sender** blocks future pairing requests from that IP until you unban it in **Settings**. Devices sharing the IP are affected. **Information** shows the listening address, platform, pairing status, activity and font licenses. Use the arrow keys to select a button, Enter to activate it and Escape to go back or stop an active deployment. On Linux, a controller's D-pad, A and B do the same, except that Airload ignores the controller while a deployment is active.

Under **Settings**, pause the receiver, enter an IP and port and choose **Apply and start**. The address setting lasts until you quit. Pairing survives restarts.

The graphical receiver uses Iced. Building it on Linux needs the libudev development files (`libudev-dev` on Debian and Ubuntu). Build with `cargo build --locked --no-default-features` for a CLI-only binary.

## Steam Deck

This installs the receiver for the current user, without root. It has not been tested on a Steam Deck yet.

1. In Desktop Mode, with Steam running, download and extract `airload-linux-x86_64.tar.gz` from [GitHub Releases](https://github.com/itisrazza/airload/releases).
2. Double-click `install.sh` and choose **Execute**, or run it from a terminal. On SteamOS it also adds Airload to your Steam library.
3. Open **Airload** from Steam. It listens on every network interface on port 4587.
4. Find the Deck's IP address in its network settings, then [pair](#pair-two-machines) from the workstation.

The shortcut checks GitHub Releases each time it opens. It installs a newer stable release after verifying it against that release's `SHA256SUMS`, then starts the receiver. If the check or download fails, the installed version opens. The checksum catches a damaged download, not a compromised release. To avoid updates, run `~/.local/share/airload/airload gui` directly.

To uninstall, remove the shortcut from Steam, then delete `~/.local/share/airload` and `~/.local/share/applications/airload.desktop`. Pairing is kept separately in `~/.airload`.

## Try the terminal receiver on one machine

Build with a current stable Rust toolchain. In the first terminal, run

```sh
cargo build --locked --bins --examples
target/debug/airload serve
```

In another terminal in the same checkout, run

```sh
target/debug/airload run target/debug/examples/probe -- "first deployment"
target/debug/airload run target/debug/examples/probe -- --fail
target/debug/airload run target/debug/examples/probe -- --wait
```

The probe prints the receiver's OS and CPU. The second command exercises stderr and returns 7. Press Ctrl+C during the third to stop the app. The receiver stays ready for the next deployment. Ctrl+C in the receiver closes it. On Windows, use the corresponding .exe paths.

For a directory, give the entry point relative to the bundle root. The child starts in that root with stdin closed. Everything after `--` is passed as individual arguments.

```sh
target/debug/airload run ./build --exec bin/game -- --debug
```

## Pair two machines

Start Airload on the target. Use its own LAN address instead of this example. The default address is loopback only.

```sh
# Receiver (or use airload gui with the same --bind)
airload serve --bind 192.168.1.30:4587

# Workstation
airload run ./build --exec game --device 192.168.1.30:4587
```

Enter the PIN displayed by the receiver when prompted on the workstation, or choose **Trust** on a graphical receiver. The PIN lets both machines verify each other. **Trust** skips that check, so another device on the network could impersonate either machine. Use the PIN unless you trust the network. Only share it with the workstation you want to authorize. The terminal receiver prints the PIN to stderr, so keep that output private. Each PIN allows one connection attempt within two minutes. Restart the terminal receiver after a failure or expiry.

To pair before sending a build, use `airload pair --device 192.168.1.30:4587`. The original `--peer` option has been removed. Both ends must use v0.3.0 or later, or both an earlier version, for first-use pairing. Existing pairings keep working.

- First use opens TCP on the same port number as the UDP receiver. Airload exchanges public certificates and uses [RustCrypto SPAKE2](https://docs.rs/spake2/0.4.0/spake2/) with confirmation tags covering both certificates. The PIN and private keys stay off the wire. Choosing **Trust** accepts the exchanged certificates without the PIN proof. The GUI waits for a new request after a failed attempt. The terminal receiver exits after a failed attempt and requires only the PIN. The pairing implementation has not been independently audited.
- Deployments and tunnels require mutually authenticated QUIC over UDP and an exact match to the paired certificate. A receiver trusts one client. A workstation saves a certificate per receiver IP and port. Trust is stored under `~/.airload` or `--identity DIR`. Keep this directory private and outside any uploaded build.
- If the certificate changes, verify why before resetting trust. To revoke a client, pause the receiver and choose **Settings → Forget paired sender → Confirm forget**, or stop the receiver and run `airload forget --client` there. To remove the corresponding workstation record, run `airload forget --device 192.168.1.30:4587` on the workstation. Restart the receiver to pair again. Reset both records if pairing was interrupted after only one side saved trust, or if the address changed.

**Only trust people and builds you would let run programs as your user.** The child inherits the receiver's environment and user permissions. It has no sandbox. Keep the receiver on a trusted network and close it after testing.

## Debug tunnels

```sh
airload run ./build --exec game -R tcp:6007:127.0.0.1:6007
airload run ./build --exec game -L tcp:9000:127.0.0.1:9001
```

With `-R`, the game connects to receiver port 6007 to reach the workstation debugger. With `-L`, a workstation client connects to local port 9000 to reach receiver port 9001. Both ends use loopback IPs. Repeat flags for up to 32 tunnels. Listeners exist only for the session.

## Godot editor plugin

The plugin exports a debug build, sends it to a paired receiver and runs it there, with optional remote debugging. It is tested with Godot 4.7.

1. Extract `airload-godot.zip` from [GitHub Releases](https://github.com/itisrazza/airload/releases) into your project folder, or copy `integrations/godot/addons` there from this repository. Use `airload` from the same release. Enable **Airload** under **Project → Project Settings → Plugins**.
2. Add a Linux, Windows or macOS preset under **Project → Export**, matching the receiver's OS and CPU, and install the export templates.
3. Pair from a terminal first with `airload pair --device 192.168.1.30:4587`. The plugin never prompts for a PIN.
4. Open the **Airload** bottom panel. Enter the path to the `airload` executable and the receiver address, choose the preset and select **Run**. An editor started from the desktop may not see your shell's `PATH`, so prefer an absolute path.

Export messages and game output appear in **Output**. **Stop** ends the game on the receiver, as does closing the editor.

To use the debugger, turn on **Debug → Keep Debug Server Open** and tick **Remote debug**. The port defaults to the editor's **Network → Debug → Remote Port** setting. The game connects to loopback port 6008 on the receiver (6007 if the editor uses 6008), which Airload tunnels back to the editor. The editor can keep its default loopback **Remote Host**.

## Other integrations

Each integration lives in its own folder under `integrations` and calls the `airload` executable. Use `airload run --non-interactive`, which refuses unpaired receivers instead of asking for a PIN and stops the app when it reads a byte or EOF on stdin. It was called `--editor` in v0.2.0, and that name still works.

## Scope and verification

- Send a build compatible with the receiver OS and CPU, including dependencies. Airload does no translation or compilation. Use a standalone executable or an unpacked directory with regular files. Symlinks and special files are rejected. Empty directories are omitted.
- Uploads use a fresh temporary directory, SHA-256 verification, an 8 MiB header limit, up to 100,000 files, 1 GiB per file and 4 GiB total. Ensure the temporary volume has space and permits execution. Store saves outside the staging directory.
- One active deployment per receiver. Unix cancellation sends SIGTERM to the process group and allows the leader up to two seconds before SIGKILL. Processes that detach from the group can escape cleanup. Windows currently stops only the immediate child. A network outage can take about 15 seconds to detect.
- Tested locally on Apple Silicon macOS. Linux, Windows and Steam Deck Gaming Mode still need validation. The CI matrix covers desktop loopback tests. Discovery, UDP and UNIX forwarding, controller navigation and integrations for other engines are pending.

Run the checks with

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --bins --examples
python3 tests/loopback.py
python3 tests/linux_installer.py
```

The Python test uses temporary identities, a real receiver and the compiled probe. It exercises PIN pairing, rejection, persistence, certificate mismatches, revocation, native execution, assets, arguments, output, exit codes, concurrent-session refusal, TCP half-close in both tunnel directions and Unix cancellation.

## CI builds

The Airload CI workflow runs on pushes, pull requests and manual runs. Each platform checks formatting, Clippy, CLI-only compilation and unit tests, then runs the loopback suite against the optimized executable. Each successful job uploads its package for 14 days. Download it from the workflow run’s **Artifacts** section.

| Platform | Package | Contents |
| --- | --- | --- |
| Windows x86-64 | `airload-windows-x86_64.zip` | `airload.exe` |
| Linux x86-64 | `airload-linux-x86_64.tar.gz` | `airload`, `install.sh` and its shortcut files |
| macOS Apple Silicon | `airload-macos-arm64.tar.gz` | `Airload.app` and an `airload` symlink |
| macOS Intel | `airload-macos-x86_64.tar.gz` | `Airload.app` and an `airload` symlink |

The client, terminal receiver and graphical receiver share one executable. On macOS, keep the CLI symlink beside the ad-hoc signed app bundle. CI does not notarize builds or publish releases.

To test a release build locally, run `cargo build --locked --release --bin airload --example probe` followed by `python3 tests/loopback.py --release`.

## Releases

Pushing a version tag such as `v0.1.0` runs **Airload Release**. It reuses the CI matrix, checks all four archives, adds the Godot plugin as `airload-godot.zip` and publishes them with generated notes and `SHA256SUMS` on [GitHub Releases](https://github.com/itisrazza/airload/releases). A suffix such as `-beta.1` marks the release as a prerelease. These assets remain available beyond the CI artifact retention period.

Before tagging, update the package version and macOS bundle metadata in the commit you plan to release. The release fails if the tag and package version differ, as Steam Deck updates rely on them matching. To test the entire build and checksum process without publishing, select **Actions → Airload Release → Run workflow**.

To verify a downloaded package, compare its SHA-256 digest with the matching entry in `SHA256SUMS`. Use `sha256sum` on Linux, `shasum -a 256` on macOS or `Get-FileHash -Algorithm SHA256` in PowerShell.
