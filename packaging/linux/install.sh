#!/usr/bin/env bash
# Install or update Airload for the current user. The launcher passes --update,
# which leaves the Steam library alone.
set -euo pipefail

source_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
data_dir=${XDG_DATA_HOME:-$HOME/.local/share}
app_dir=$data_dir/airload
shortcut=$data_dir/applications/airload.desktop
steam_marker=$app_dir/added-to-steam

# Double-clicking the script in a file manager gives it no terminal.
say() {
  echo "$1"
  if [[ ! -t 1 ]] && command -v kdialog >/dev/null; then
    kdialog --title Airload --msgbox "$1" || true
  fi
}

# Rename into place, as the launcher and receiver may be running.
place() {
  local mode=$1 source=$2 target=$3
  install -m "$mode" "$source" "$target.new"
  mv -f "$target.new" "$target"
}

if [[ $EUID -eq 0 ]]; then
  say "Run the Airload installer as your own user, without sudo."
  exit 1
fi

mkdir -p "$app_dir" "$data_dir/applications"
place 644 "$source_dir/airload.svg" "$app_dir/airload.svg"
place 755 "$source_dir/airload-receiver" "$app_dir/airload-receiver"
template=$(<"$source_dir/airload.desktop")
# Quoted because bash 5.2 expands & in a replacement.
desktop_entry=${template//@APP_DIR@/"$app_dir"}
echo "$desktop_entry" > "$shortcut.new"
chmod 755 "$shortcut.new"
mv -f "$shortcut.new" "$shortcut"
# Last, because its version decides whether an update is still needed.
place 755 "$source_dir/airload" "$app_dir/airload"

if [[ ${1:-} == --update ]]; then
  exit 0
fi

if [[ -e $steam_marker ]]; then
  say "Airload is up to date. Your existing Steam shortcut still works."
elif command -v steamos-add-to-steam >/dev/null && steamos-add-to-steam "$shortcut"; then
  touch "$steam_marker"
  say "Airload is installed. Look for it under Non-Steam in your Steam library."
else
  say "Airload is installed. To use it from Steam, right-click Airload in the application menu and choose Add to Steam."
fi
