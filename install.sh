#!/data/data/com.termux/files/usr/bin/bash
set -e

pkg update -y
pkg install -y python termux-api termux-tools
python -m pip install --upgrade pip
python -m pip install -r requirements.txt

echo "FamilyPing dependencies installed. Run: python ping.py --help"
