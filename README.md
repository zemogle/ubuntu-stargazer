# Ubuntu Stargazer

This repository has two parts:

- `observe.py`: a command-line tool that slews a Seestar S30 to a named object, stacks it, and downloads the results.
- `observe/`: a static web page for browsing the sky, choosing deep-sky targets and creating an observation request (ConfigDB JSON).

## Requirements

- Python 3.14 (the virtual environment in this repository was built with it).
- A Seestar S30 on the network, reached through the local `seestar-wormhole` proxy, which must forward the telescope's HTTP port 80 to `127.0.0.1:8080`.
- Internet access, for name resolution (`plan.resolve_name`) and for the sky map assets loaded from jsDelivr.

## Running observe.py

```bash
uv run python observe.py --target M31
```

### Options

| Option | Description |
| --- | --- |
| `-t`, `--target` | Object name, for example `M31`, `M45` or `NGC 7000`. Required. |
| `-n`, `--name` | Unique name for this observation. Defaults to `<target>_<YYYYmmdd_HHMMSS>`, for example `M31_20261214_153000`. |
| `-d`, `--download` | Download files from a previous observation of the target. Does not slew or stack. |
| `-i`, `--image` | Create JPEGs from FITS files already downloaded for the target. Does not contact the telescope. |

`-d` and `-i` cannot be used together. If neither is given, the script asks whether to start a new observation or download from a previous one.

### What a new observation does

1. Looks up the target's coordinates and stops if the object is below 30° altitude.
2. Stops any running view and sets the stack exposure to 60 s.
3. Slews to the target and waits for the goto to finish.
4. If the plate solve fails after the goto, takes a 60 s test exposure, downloads it and checks it for stars.
   - If no stars are found, it reports that the telescope may be clouded over or the enclosure may be closed, and asks `Continue with the 5 minute stack? [yes/no]`. Answering `no` stops the view and exits.
5. Starts a 5 minute stack, waits for it, and downloads the new files to `downloads/<observation name>/`.
6. Creates a stacked JPEG for each downloaded set.

The observation name is also the folder name on the telescope, so use `--name` only if you want that folder name.

### Examples

```bash
# New observation with an automatic name
uv run python observe.py -t M31

# New observation with a chosen name
uv run python observe.py -t M31 -n m31_autumn_run1

# Download files from earlier observations of M31
uv run python observe.py -t M31 -d

# Rebuild JPEGs from downloaded FITS files
uv run python observe.py -t M31 -i
```

Downloaded files are saved under `downloads/`.

## Testing with the Mock Seestar Server

If you do not have a physical Seestar S30/S50 telescope connected, you can run the mock telescope server, which emulates UDP discovery (port 4720), TCP JSON-RPC control (port 4700), and the HTTP file server (port 8080):

```bash
uv run python mock_seestar.py
```

See the module docstring in `mock_seestar.py` for details on the expected Seestar API architecture and protocol specification.

## Launching the observe/ web app

The page loads `js/targets.json` with `fetch`, which browsers block when the file is opened directly. Serve the `observe/` folder over HTTP:

```bash
cd observe
python3 -m http.server 8000
```

Then open <http://localhost:8000> in a browser.

The page needs internet access for the Celestial sky-map library and its star data, which are loaded from jsDelivr, and for the Vanilla CSS framework.

To use it:

1. Choose a telescope site.
2. Set the observation time (UTC).
3. Open **Deep sky targets**, choose a category and pick a target.
4. Select **Create ConfigDB JSON** to produce the observation request summary.

The web app does not start `observe.py`. To observe a target, run `observe.py` with the target name from the web app.
