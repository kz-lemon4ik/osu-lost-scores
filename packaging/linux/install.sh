#!/bin/sh
set -eu

APP_ID="moe.scans.OsuScans"
EARLIER_ID="kz.lemon4ik.LostScores"
HERE="$(cd "$(dirname "$0")" && pwd)"
DATA="${XDG_DATA_HOME:-$HOME/.local/share}"
BIN="${XDG_BIN_HOME:-$HOME/.local/bin}"
if [ -d "$HERE/icons" ]; then
    ICONS="$HERE/icons"
else
    ICONS="$HERE/../../crates/lost-scores-gui/assets/icon"
fi

if [ -f "$HERE/osu-scans-gui" ]; then
    mkdir -p "$BIN"
    for program in osu-scans-gui osu-scans; do
        cp "$HERE/$program" "$BIN/$program.new"
        mv -f "$BIN/$program.new" "$BIN/$program"
    done
    binary="$BIN/osu-scans-gui"
    echo "installed osu-scans-gui and osu-scans into $BIN"
    for program in lost-scores-gui lost-scores; do
        if [ -f "$BIN/$program" ]; then
            rm -f "$BIN/$program"
            echo "removed $BIN/$program, the program under its earlier name"
        fi
    done
elif binary="$(command -v osu-scans-gui)"; then
    :
else
    binary=""
    echo "warning: osu-scans-gui is not on PATH; the launcher will not start it until it is" >&2
fi

mkdir -p "$DATA/applications"
for size in 16 24 32 48 64 128 256 512; do
    target="$DATA/icons/hicolor/${size}x${size}/apps"
    mkdir -p "$target"
    cp "$ICONS/lemon-$size.png" "$target/$APP_ID.png"
    rm -f "$target/$EARLIER_ID.png"
done

case "$binary" in
    *[\"\`\$\\%]*)
        echo "warning: the launcher cannot hold the path $binary; it will start osu-scans-gui from PATH" >&2
        binary=""
        ;;
esac

desktop="$DATA/applications/$APP_ID.desktop"
if [ -n "$binary" ]; then
    EXEC_LINE="Exec=\"$binary\"" \
        awk '/^Exec=/ { print ENVIRON["EXEC_LINE"]; next } { print }' "$HERE/$APP_ID.desktop" > "$desktop.new"
    mv -f "$desktop.new" "$desktop"
else
    cp "$HERE/$APP_ID.desktop" "$desktop"
fi

rm -f "$DATA/applications/$EARLIER_ID.desktop"
if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$DATA/applications" || true
fi
if [ -f "$DATA/icons/hicolor/icon-theme.cache" ] && command -v gtk-update-icon-cache >/dev/null 2>&1; then
    gtk-update-icon-cache -q -t "$DATA/icons/hicolor" || true
fi

echo "installed $desktop"
