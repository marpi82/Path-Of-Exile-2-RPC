<img width="800" height="500" alt="2" src="https://github.com/user-attachments/assets/30d06f66-797b-4c52-9895-344c42ecadff" />

# Path of Exile 2 Discord Rich Presence

Discord Rich Presence for **Path of Exile 2**. This repository is a fork of
[ezbooz/Path-Of-Exile-2-RPC](https://github.com/ezbooz/Path-Of-Exile-2-RPC)
with Linux Steam/Proton support.

## Linux changes

- Detects the Proton `PathOfExileSteam.exe` process and tails `Client.txt`.
- Reconstructs the current game session from process start time.
- Keeps character identity unknown until a current-session level-up.
- Reconnects to Discord after IPC loss and republishes the latest snapshot.
- Clears presence on game exit, Ctrl+C and SIGTERM.
- Discovers native Discord and Flatpak Discord IPC sockets on Linux.

Linux with Steam/Proton and Discord was operator-tested. Windows named pipes
and the PyInstaller executable have not been independently verified in this
Linux release.

## Install on Linux

1. Install Python 3.9 or higher. This Linux implementation was tested with
   Python 3.13, psutil 7.2.2 and pypresence 4.6.2.
2. Create a virtual environment and install dependencies:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

3. Start Path of Exile 2 through Steam.
4. Start Discord.
5. Run the monitor:

```bash
.venv/bin/python main.py
```

`POE2_LOG_PATH` can override the Client.txt location when Steam is installed
outside the default library paths.

## Steam and Proton

On Linux the game runs as a Proton process named `PathOfExileSteam.exe`.
The monitor looks for that process and reads the Steam Client.txt log.

Default log locations, in search order:

- `~/.steam/steam/steamapps/common/Path of Exile 2/logs/Client.txt`
- `~/.steam/root/steamapps/common/Path of Exile 2/logs/Client.txt`
- `~/.local/share/Steam/steamapps/common/Path of Exile 2/logs/Client.txt`
- `~/.steam/debian-installation/steamapps/common/Path of Exile 2/logs/Client.txt`
- `~/.var/app/com.valvesoftware.Steam/.local/share/Steam/steamapps/common/Path of Exile 2/logs/Client.txt`

If the log is elsewhere, set the full path:

```bash
export POE2_LOG_PATH="$HOME/.steam/steam/steamapps/common/Path of Exile 2/logs/Client.txt"
.venv/bin/python main.py
```

The official standalone client is not supported.

## Discord IPC, including Flatpak

Discord must be running so the monitor can publish Rich Presence. On Linux the
monitor searches for `discord-ipc-*` sockets under:

- `$XDG_RUNTIME_DIR`
- `$XDG_RUNTIME_DIR/snap.discord`
- `$XDG_RUNTIME_DIR/app/com.discordapp.Discord` (Flatpak Discord)
- `$XDG_RUNTIME_DIR/app/com.discordapp.DiscordCanary`

No extra Flatpak permission is required when Discord already exposes its IPC
socket in the user runtime directory. If presence never appears, confirm that
one of those sockets exists and that Discord is logged in, then restart the
monitor.

## Tests

```bash
.venv/bin/python -m unittest discover -s tests -v
```

The tests use synthetic log lines and fake Discord connections. They do not
require a running game or Discord client.

## Features

- Rich Discord presence for Path of Exile 2
- Character details after a current-session level-up
- Zone and area level from Client.txt
- Class or ascendancy image when identity is known
- Session timer based on the game process start time

## Known limitations

- Character name, class and level stay hidden until the current session logs a
  level-up. Until then Discord shows `Path of Exile 2`.
- Character selection and the main menu are both reported as `In menus`.
- Death log lines are not used as character identity.
- Linux Steam library layouts other than the searched defaults need
  `POE2_LOG_PATH`.
- Windows IPC and the packaged `.exe` are unverified in this Linux release.
- The original Windows release builds remain on the upstream repository:
  https://github.com/ezbooz/Path-Of-Exile-2-RPC/releases

## Original install notes

The upstream project also documents a Windows workflow:

1. Install Python 3.9 or higher.
2. Install the required libraries using pip: `pip install -r requirements.txt`
3. Run the script: `python main.py`
4. Ensure that Discord is running.

## Acknowledgements

- Original project: [ezbooz](https://github.com/ezbooz/Path-Of-Exile-2-RPC)
- [adainrivers](https://github.com/adainrivers/poe2-data) — map data and resources
- [Miksuu](https://github.com/Miksuu) — code contributions

## License

This project is open-source under the [MIT License](LICENSE).
The original copyright notice is retained in `LICENSE`.
