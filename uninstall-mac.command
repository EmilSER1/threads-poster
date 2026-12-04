#!/bin/zsh
LABEL="local.threadsposter"
launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
rm -f "$HOME/Library/LaunchAgents/$LABEL.plist"
rm -rf "$HOME/Applications/Threads Poster.app" "$HOME/Library/Application Support/ThreadsPoster/app" "$HOME/Library/Application Support/ThreadsPoster/node"
echo "Программа удалена."
echo "Ваши посты и токен сохранены в ~/Library/Application Support/ThreadsPoster/data.db"
echo "Чтобы стереть и их, удалите эту папку вручную."
