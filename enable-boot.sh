#!/data/data/com.termux/files/usr/bin/bash
set -e

project_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
config_file="$HOME/.familyping_config.json"
boot_dir="$HOME/.termux/boot"
boot_script="$boot_dir/start-familyping"

if [ ! -f "$config_file" ]; then
    echo "No FamilyPing config found. Start child mode once with its pairing code, then run this script again." >&2
    exit 1
fi

if ! command -v python >/dev/null 2>&1; then
    echo "Python is missing. Run bash install.sh first." >&2
    exit 1
fi

mkdir -p "$boot_dir"
printf '%s\n' \
    '#!/data/data/com.termux/files/usr/bin/sh' \
    "cd \"$project_dir\" || exit 1" \
    "exec python \"$project_dir/ping.py\" --role child >> \"\$HOME/familyping.log\" 2>&1" \
    > "$boot_script"
chmod 700 "$boot_script"

echo "FamilyPing will start after reboot and user unlock, using the saved child config."
echo "Logs: $HOME/familyping.log"
echo "To disable autostart, remove: $boot_script"
