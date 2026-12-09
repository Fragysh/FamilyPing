# FamilyPing

FamilyPing is a small, open-source Python CLI for a parent to request the
location of a **consenting** child's Android phone. It sends a ping over MQTT;
the child's Termux app obtains a one-time location and returns copy-pasteable
coordinates and a Google Maps link. During an MQTT outage, the child mode also
stores a location immediately and then every 30 minutes until reconnection.

## Requirements

- Android phones with Termux and Termux:API installed from **F-Droid**. Do not
  use the outdated Google Play builds.
- Python 3 and an internet connection on both phones.
- The same pairing code (and optional secret) configured on both devices.

Install the F-Droid Termux app and the matching Termux:API app from F-Droid on
each device. Open Termux, then place `ping.py`, `requirements.txt`, and
`install.sh` in the same directory on each phone. From that directory run:

```sh
chmod +x install.sh
./install.sh
```

The script updates Termux packages, installs Python, Termux:API and Termux
tools, and installs `paho-mqtt`.

## Pair the devices

Start the parent first:

```sh
python ping.py --role parent
```

On its first run, FamilyPing creates and saves a high-entropy pairing code at
`~/.familyping_config.json`. Share the displayed code privately with the child
(for example, in person), not in a public chat. The child's device should run:

```sh
python ping.py --role child --pairing-code 'PASTE_THE_CODE_HERE'
```

Both devices save the pairing configuration locally, so the code does not need
to be entered again after restart. Keep the config file private; it contains
the pairing material. To use an additional shared secret, pass the same value
on both devices the first time:

```sh
python ping.py --role parent --secret 'a-long-random-secret'
python ping.py --role child --pairing-code 'PASTE_THE_CODE_HERE' --secret 'a-long-random-secret'
```

The default broker is `broker.hivemq.com`, using TLS on port 8883. Broker and
transport can be changed consistently on both devices:

```sh
python ping.py --role parent --broker broker.hivemq.com --transport tls
```

`--transport tcp` uses port 1883 and sends MQTT traffic without TLS; avoid it
outside a trusted network. Override ports with `--port`. Existing settings can
also be changed by supplying the corresponding command-line options again.

The parent sends a ping immediately, displays the result, and waits for Enter
before sending another. The child stays connected and listens for pings. While
MQTT is disconnected, it records a location immediately and every 30 minutes;
when reconnected it sends the outage start time, the last previously recorded
location (if available), and the offline samples. Use Ctrl+C to stop either
mode.

Offline records are kept in `~/.familyping_offline_history.json` on the child's
phone. The child retries the history every minute until the parent receives it
and acknowledges it, so the parent can come online later as long as the child
remains connected. If the child process stops before acknowledgement, it keeps
the records locally for its next run. The last-known-before-outage point is the
most recent earlier location sample (usually a previous ping response), so its
timestamp matters.

## Android permissions, wake lock, and battery settings

On the child's phone:

1. Open Android **Settings → Apps → Termux:API → Permissions → Location** and
   grant location access. Select **Allow all the time** if Android offers it,
   and enable precise location.
2. Open **Settings → Apps → Termux → Battery** and set battery usage to
   **Unrestricted** (or disable battery optimization for Termux).
3. Do the same for **Termux:API**. Menu names vary by Android manufacturer.
4. Start the child command while Termux is open. FamilyPing runs
   `termux-wake-lock` while it listens; keep the ongoing Termux notification
   visible and do not force-stop Termux.
5. To release the wake lock after stopping FamilyPing, run
   `termux-wake-unlock` in Termux if needed.

Android may still restrict network/location access in power-saving modes.
Keep the phone online, location services enabled, and test the setup before
relying on it.

### Optional: start child mode after reboot

With the child's agreement, install the separate **Termux:Boot** Android app
from the same source as Termux, then open Termux:Boot once. Start child mode
manually at least once so its pairing config is saved. From the FamilyPing
directory, enable startup with:

```sh
bash enable-boot.sh
```

The script starts child mode after a reboot, once Android has unlocked the
user profile. It does not start on every screen unlock. Keep the Termux,
Termux:Boot, and Termux:API battery settings unrestricted. The child process
continues to show Termux's ongoing notification and can still be stopped or
disabled by the phone's user. To disable autostart, remove the boot script:

```sh
rm ~/.termux/boot/start-familyping
```

## Consent and privacy

Only pair devices with the child's informed, ongoing consent. The child mode
states that it records locations during MQTT outages; Android/Termux displays
an ongoing notification while the process uses a wake lock. The child can stop
the listener at any time with Ctrl+C or by closing Termux.

FamilyPing derives its MQTT topic namespace using SHA-256 of the pairing code
and optional secret. TLS is enabled by default, but **a hashed topic on a
public MQTT broker is not access control or end-to-end encryption**. Anyone
who obtains the pairing material may listen or send requests, and a public
broker can observe topic and message metadata. Use a long random pairing code,
share it privately, and prefer a broker you control with authentication and
access controls for stronger privacy. Offline location history is stored
unencrypted in the child's private Termux files, then shown to the parent when
received. Delete `~/.familyping_offline_history.json` on the child to remove
locally pending history.

## License

FamilyPing is released under the MIT License; see [LICENSE](LICENSE).
