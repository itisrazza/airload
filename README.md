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

Under **Settings**, pause the receiver, enter an IP and port and optionally a trusted client certificate path, then choose **Apply and start**. Changes last until you quit. For repeat launches, use `airload gui --bind 192.168.1.30:4587 --peer ./workstation.der` with your own address and certificate. The same trust rules apply as for the terminal receiver below.

The graphical receiver uses Iced. Build with `cargo build --locked --no-default-features` for a CLI-only binary.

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

## Connect two machines

Build Airload for each machine. Run `airload init` on both. It prints the public certificate path under `~/.airload`. Use `--identity DIR` for a separate identity.

Exchange **only cert.der** over a trusted channel and verify each file came from the intended peer. Never send key.der or include the identity directory in a build. Start the receiver with the client's public certificate and an explicit LAN interface, then run the client with the receiver's public certificate. Replace the example IP with the receiver's address.

```sh
# Receiver
airload serve --bind 192.168.1.30:4587 --peer ./workstation.der
# Workstation
airload run ./build --exec game --device 192.168.1.30:4587 --peer ./receiver.der
```

Airload uses QUIC over UDP with mutual TLS. Each side trusts one certificate file. Omitting `--peer` trusts the local identity, which is convenient for same-user testing. Restart the receiver with a different peer file to replace trust. The default listener is 127.0.0.1:4587. No service is installed.

**Only trust people and builds you would let run programs as your user.** The child inherits the receiver's environment and user permissions. It has no sandbox. Keep the receiver on a trusted network and close it after testing.

## Debug tunnels

```sh
airload run ./build --exec game -R tcp:6007:127.0.0.1:6007
airload run ./build --exec game -L tcp:9000:127.0.0.1:9001
```

With `-R`, the game connects to receiver port 6007 to reach the workstation debugger. With `-L`, a workstation client connects to local port 9000 to reach receiver port 9001. Both ends use loopback IPs. Repeat flags for up to 32 tunnels. Listeners exist only for the session.

## Scope and verification

- Send a build compatible with the receiver OS and CPU, including dependencies. Airload does no translation or compilation. Use a standalone executable or an unpacked directory with regular files. Symlinks and special files are rejected. Empty directories are omitted.
- Uploads use a fresh temporary directory, SHA-256 verification, an 8 MiB header limit, up to 100,000 files, 1 GiB per file and 4 GiB total. Ensure the temporary volume has space and permits execution. Store saves outside the staging directory.
- One active deployment per receiver. Unix cancellation sends SIGTERM to the process group and allows the leader up to two seconds before SIGKILL. Processes that detach from the group can escape cleanup. Windows currently stops only the immediate child. A network outage can take about 15 seconds to detect.
- Tested locally on Apple Silicon macOS. Linux, Windows and Steam Deck Gaming Mode still need validation. The CI matrix covers desktop loopback tests. Discovery, interactive pairing, UDP and UNIX forwarding, controller navigation and engine integrations are pending.

Run the checks with

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --bins --examples
python3 tests/loopback.py
```

The Python test uses temporary identities, a real receiver and the compiled probe. It exercises rejected peers, native execution, assets, arguments, output, exit codes, concurrent-session refusal, TCP half-close in both tunnel directions and Unix cancellation.

## CI builds

The Airload CI workflow runs on pushes, pull requests and manual runs. Each platform checks formatting, Clippy, CLI-only compilation and unit tests, then runs the loopback suite against the optimized executable. Each successful job uploads its package for 14 days. Download it from the workflow run’s **Artifacts** section.

| Platform | Package | Contents |
| --- | --- | --- |
| Windows x86-64 | `airload-windows-x86_64.zip` | `airload.exe` |
| Linux x86-64 | `airload-linux-x86_64.tar.gz` | `airload` |
| macOS Apple Silicon | `airload-macos-arm64.tar.gz` | `Airload.app` and an `airload` symlink |
| macOS Intel | `airload-macos-x86_64.tar.gz` | `Airload.app` and an `airload` symlink |

The client, terminal receiver and graphical receiver share one executable. On macOS, keep the CLI symlink beside the ad-hoc signed app bundle. CI does not notarize builds or publish releases.

To test a release build locally, run `cargo build --locked --release --bin airload --example probe` followed by `python3 tests/loopback.py --release`.
