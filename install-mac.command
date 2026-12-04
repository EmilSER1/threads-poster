#!/bin/zsh
# Установка / обновление Threads Poster. Посты и токен хранятся отдельно и при обновлении не теряются.
set -e
cd "$(dirname "$0")"
SRC="$(pwd)/app"
BASE="$HOME/Library/Application Support/ThreadsPoster"
APPDIR="$BASE/app"
LABEL="local.threadsposter"
PORT=7790
echo "== Устанавливаю Threads Poster =="
mkdir -p "$APPDIR" "$HOME/Library/LaunchAgents" "$HOME/Applications" "$HOME/Library/Logs/ThreadsPoster"
cp -R "$SRC/" "$APPDIR/"

# Node.js: нужен 22.13+ (встроенная база). Если нет — качаем официальный в папку программы.
NODE="$(command -v node || true)"
ok_node() { "$1" -e 'const [a,b]=process.versions.node.split(".").map(Number);process.exit(a>22||(a===22&&b>=13)?0:1)' 2>/dev/null; }
if [ -z "$NODE" ] || ! ok_node "$NODE"; then
  NODE="$BASE/node/bin/node"
  if [ ! -x "$NODE" ] || ! ok_node "$NODE"; then
    ARCH=$(uname -m); [ "$ARCH" = "x86_64" ] && ARCH=x64
    V=v24.11.1
    echo "Скачиваю Node.js $V с nodejs.org (~50 МБ)…"
    rm -rf "$BASE/node"; mkdir -p "$BASE/node"
    curl -fL --progress-bar "https://nodejs.org/dist/$V/node-$V-darwin-$ARCH.tar.gz" | tar -xz -C "$BASE/node" --strip-components=1
  fi
fi
echo "Node: $("$NODE" -v)"

PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
cat > "$PLIST" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key><array><string>$NODE</string><string>--no-warnings</string><string>$APPDIR/server.js</string></array>
  <key>WorkingDirectory</key><string>$APPDIR</string>
  <key>EnvironmentVariables</key><dict><key>PORT</key><string>$PORT</string></dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>$HOME/Library/Logs/ThreadsPoster/out.log</string>
  <key>StandardErrorPath</key><string>$HOME/Library/Logs/ThreadsPoster/err.log</string>
</dict></plist>
PL
launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$PLIST"

APP="$HOME/Applications/Threads Poster.app"
rm -rf "$APP"
osacompile -o "$APP" \
  -e "do shell script \"launchctl kickstart gui/\$(id -u)/$LABEL >/dev/null 2>&1 || true\"" \
  -e 'delay 0.6' \
  -e "open location \"http://127.0.0.1:$PORT\""
cp "$APPDIR/icon.icns" "$APP/Contents/Resources/applet.icns" 2>/dev/null && touch "$APP" || true
xattr -dr com.apple.quarantine "$APP" 2>/dev/null || true

for i in 1 2 3 4 5 6 7 8 9 10; do curl -s -o /dev/null "http://127.0.0.1:$PORT/" && break; sleep 0.5; done
open "http://127.0.0.1:$PORT"
echo ""
echo "✅ Готово! Значок «Threads Poster» — в папке «Программы» (~/Applications), ищите через Spotlight."
echo "Программа запускается сама при включении Мака. Это окно можно закрыть."
