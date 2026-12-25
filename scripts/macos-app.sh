#!/bin/sh
# Build a local, ad-hoc signed application bundle for Finder or Steam.
set -eu
cd "$(dirname "$0")/.."
cargo build --locked --release --bin airload
app=target/release/Airload.app
mkdir -p "$app/Contents/MacOS"
cp target/release/airload "$app/Contents/MacOS/Airload"
cat > "$app/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>CFBundleExecutable</key><string>Airload</string>
<key>CFBundleIdentifier</key><string>dev.airload.receiver</string>
<key>CFBundleName</key><string>Airload</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleShortVersionString</key><string>0.3.0</string>
<key>CFBundleVersion</key><string>3</string>
<key>NSHighResolutionCapable</key><true/>
<key>NSLocalNetworkUsageDescription</key><string>Receive builds from a trusted workstation on your network.</string>
</dict></plist>
PLIST
codesign --force --sign - "$app"
echo "$app"
