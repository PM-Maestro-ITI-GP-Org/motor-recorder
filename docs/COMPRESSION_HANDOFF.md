# Compression pipeline: handoff

**Description.** Wires [impress](https://github.com/maxmaster55/impress)
(OpenZL-based compression: C++/C/Python/CLI) into the motor-data pipeline so
recordings are compressed on the RPi before they leave it, and decompressed
wherever they're read back — the GUI's download path and the AI repo's
training data path. Written 2026-08-24, updated same day once the AI-repo
side landed.

## Why

The recorder currently uploads plain `.csv` over `ssh ... cat > file` to the
data server (`maxmaster@139.185.38.211`). Separately, the AI repo's dataset
is manually gzip'd to `.csv.gz` (3.66x) before being `dvc add`-ed. Impress's
`csv` profile measured 5.32x on comparable tabular data vs 4.00x for plain
zstd — a real improvement over the gzip step, and it directly eases a
disk-space problem: the AI repo's release CI (a ~14GB hosted runner) hit
`No space left on device` extracting 75 recordings (see `AI` repo,
`new_pipeline` branch, commit `258ce42`, 2026-08-24). Smaller files on the
wire and at rest help that regardless of which stage of the pipeline adopts
impress first.

## The four repos and how they actually connect

Discovered by tracing the code, not assumed — write this down because none
of it is obvious from any single repo:

- **[impress](https://github.com/maxmaster55/impress)** — the compression
  library. Local checkout: `~/data/proj/impress`, built at
  `~/data/proj/impress/build/libimpress.so`. Up to date with origin as of
  2026-08-24. C ABI is `impress/c_api.h`:
  `impress_compress_file` / `impress_decompress_file` (and byte-buffer
  variants), profile string `"csv"` for column-aware CSV compression.
- **[motor-recorder](https://github.com/PM-Maestro-ITI-GP-Org/motor-recorder)**
  — runs on the RPi5 QNX guest. Reads the motor shared-memory ring, writes
  `.csv`, and on an `upload <file>` MQTT command pushes it to the data server
  over `ssh ... cat > file`. **Split out of `Qnx_Hypervisor_rbye`** (used to
  live at `src/motor_recorder` there) — that copy in
  `~/data/software/Qnx_Hypervisor_rbye/src/motor_recorder` is now stale and
  not what ships; don't edit it for this feature. Built under Yocto by the
  `motor-recorder` recipe in `meta-qnx-guest`
  (`~/data/software/qnx-yocto/meta-qnx-guest/recipes-apps/motor-recorder/`).
- **[motor_recorder_gui](https://github.com/PM-Maestro-ITI-GP-Org/motor_recorder_gui)**
  — the operator GUI. Pulled into
  [PdM_Maestro_devApp](https://github.com/PM-Maestro-ITI-GP-Org/PdM-Maestro_gui)
  as the `apps/data_collection` submodule (branch `feat/maestro-integration`).
  Sends MQTT commands to the recorder; on `upload` completion, receives a
  `{"state":"stopped","url":"user@host:/path/to/file"}` message and SCPs that
  exact path down (`MqttClient::startScpProcess` in `mqttclient.cpp`).
- **[AI](https://github.com/PM-Maestro-ITI-GP-Org/AI)** — trains the model.
  **`main` is a stub** (README + CI workflow registration only); the real
  pipeline lives on **`new_pipeline`**, which is under active development —
  see "Live collaborator" below. `release.yml` does `dvc pull data/rig` over
  SSH from the same data server, then `host_pipeline/build_features_rig.py`
  reads the CSVs via pandas, which currently decompresses `.csv.gz` because
  it recognizes the extension automatically.

Data server (`139.185.38.211`) is the hub: the recorder uploads to it, the
GUI downloads from it, and DVC's remote *is* it (over SSH). One compression
format touches all three once fully wired.

## What's done (this session)

All three are **local commits, not pushed** — nothing has left this machine.

1. **`motor-recorder`** (`~/data/proj/motor-recorder`, commit `a511378`).
   `upload_thread()` now compresses `job->path` with
   `impress_compress_file(..., "csv", ...)` into `<name>.csv.zl` immediately
   before the ssh transfer, and uploads that instead. The on-disk `.csv` is
   untouched — local file listing, delete, and the MQTT chunked
   `download <file>` command all still see and use plain `.csv`; only the
   file that reaches the server changes shape. On compression failure it
   logs to stderr and falls back to the plain `.csv` rather than losing the
   recording. `Makefile` gained `IMPRESS_INCDIR`/`IMPRESS_LIBDIR`
   (same shape as the existing `MQTT_INCDIR`/`MQTT_LIBDIR`).

   **Verified:** the exact `impress_compress_file`/`impress_decompress_file`
   call pattern used here was round-trip tested against the real host build
   of libimpress (compress then decompress a sample CSV, byte-for-byte
   match). **Not verified:** compiling `recorder.c` itself — that needs the
   QNX SDP (`qcc -Vgcc_ntoaarch64le`), which isn't set up on this machine.

2. **`motor_recorder_gui`** (`apps/data_collection` submodule inside
   `PdM_Maestro_devApp`, commit `4129b9b`). `startScpProcess` detects a
   `.zl`-suffixed remote path, downloads it to a `.zl` side file, then runs
   `impress_decompress_file` into the originally-requested local path before
   handing off to the existing `fileDownloaded`/save/graph-viewer code —
   none of which changed. A plain (uncompressed) remote path skips all of
   this and behaves exactly as before. `impress` is wired as an **optional**
   CMake dependency (`WITH_IMPRESS`/`HAVE_IMPRESS`), mirroring how Paho MQTT
   is already handled in this file: without the library the build still
   succeeds, but a `.zl` download fails with a clear error instead of
   silently handing garbage bytes to the CSV parser.

   **Not verified:** this needs a full Qt6 build environment
   (`Qt6::Quick/Qml/Network/Widgets/QuickControls2` ≥ 6.5) this machine
   doesn't have configured; only reviewed by hand against the existing code
   paths and the recorder's actual JSON field names
   (`mqtt_client_publish_stop_metadata`'s `"url"` field, confirmed to carry
   the `.zl` suffix once the recorder change is in place).

3. **`AI`** (`~/data/proj/AI`, branch `new_pipeline`, commit `4e6019d`, on top
   of the collaborator's `e5157a7`). `load_file()` in
   `host_pipeline/data_building.ipynb` (edited via `nbformat`, not by hand —
   `build_features_rig.py` asserts the notebook has exactly 7 code cells)
   now decompresses a `.csv.zl` path with `impress.decompress()` into an
   in-memory buffer before `pd.read_csv`, falling through to the existing
   `pd.read_csv(path)` for `.csv`/`.csv.gz`. `impress` is imported inside
   that branch only — a gzip-only run (every real run today, since no `.zl`
   recordings exist on the server yet) never needs it installed, and nothing
   was added to `requirements.txt` or either CI workflow. The manifest
   builder's extension filter and its session-name stem computation both
   also now recognize `.zl`, mirroring the existing `.gz` handling exactly
   (same silent-skip failure mode the `.gz` support was added to fix).
   `data/README.md` and `docs/mlops.md` updated to document the new format
   alongside gzip.

   **Verified:** the decompression branch itself — compressed a CSV with
   `impress.compress`, ran it through the literal code now in `load_file`,
   confirmed the resulting dataframe matches the uncompressed original
   exactly (`pandas.DataFrame.equals`). Also re-verified the manifest
   filter/stem logic against `.csv`, `.csv.gz`, `.csv.zl`, and a
   mixed-case name. **Not verified:** this repo's own test suite (`pytest
   MLops/tests`, the parity/smoke CI jobs) doesn't exercise the `.zl` branch
   at all — the synthetic data those generate is always plain `.csv`. No
   real `.csv.zl` file has been through the actual notebook end to end,
   because none exists on the data server yet (that needs the recorder
   change above, on hardware, first).

## What's deliberately not done

- **`qnx-yocto`** — no recipe added, on explicit instruction this session.
  This means **the recorder change above does not build under Yocto yet**:
  `motor-recorder_1.0.bb` has no `impress` in `DEPENDS` and nothing stages
  `impress/c_api.h` / `libimpress` into the sysroot. A manual QNX-SDP build
  with `IMPRESS_INCDIR`/`IMPRESS_LIBDIR` pointed at a cross-built impress
  works today; a Yocto image build does not, until a recipe exists. Next
  session: add `meta-qnx-guest/recipes-apps/impress/impress_<ver>.bb`
  (follow the `motor-recorder_1.0.bb` pattern — `inherit qnx-sdp qnx-src`,
  `QNX_SRC_REPO` pointed at `maxmaster55/impress`, CMake-based `do_compile`/
  `do_install` since impress already ships a CMake install target), then add
  `impress` to `motor-recorder`'s `DEPENDS` and pass
  `IMPRESS_INCDIR`/`IMPRESS_LIBDIR` in its `EXTRA_OEMAKE`, same as the
  existing `MOTOR_HEADERS`/`MQTT_INCDIR`/`MQTT_LIBDIR` lines.
- **`impress` in `AI`'s `requirements.txt` / CI** — deliberately not added.
  It's only imported inside `load_file`'s new branch, so nothing installs it
  today and neither CI workflow changed. Wiring it in for real (installing
  impress — and OpenZL, which its CMake build fetches — on the runner) is a
  separate decision, and this session's collaborator was, the same day,
  actively fighting that exact runner's disk space (`No space left on
  device` mid-extraction, see `258ce42`). Adding a new native build to that
  runner belongs to whoever owns that fight, not folded in silently here.

## Collaborator on `new_pipeline`

`new_pipeline` is the branch this project actually works on — not a
bystander branch. As of this update it had five commits today (2026-08-24)
from `abdelrahmankhaled14`, the most recent (`e5157a7`) shortly before the
AI-repo commit above was made on top of it: three about a CI disk-space
failure and a stale-cache bug that silently undercounted recordings (42 vs
the correct 75), two more hardening CI further. This session's commit
(`4e6019d`) sits on top of `e5157a7` — fetched and reset to it first, not
built on a stale base. Re-check `git log origin/new_pipeline` before doing
anything further here; this session did not push.

## What's actually next

1. Get a QNX SDP environment set up (or ask whoever has one) to build-verify
   `motor-recorder`'s change, and a Qt6 ≥ 6.5 environment for
   `motor_recorder_gui`'s.
2. Decide whether to push the three local commits (`motor-recorder`
   `a511378`, `data_collection` `4129b9b`, `AI` `4e6019d`) — not done
   automatically; needs an explicit go-ahead per session, since all three are
   shared repos, and `AI` specifically has someone else actively pushing to
   the same branch.
3. Add the `impress` Yocto recipe (see above) so the recorder change actually
   ships in an image build.
4. On-hardware test: record something small, confirm `<name>.csv.zl` lands
   on the data server, confirm the GUI downloads and decompresses it back to
   an identical CSV, and confirm `load_file` reads that same file correctly
   once it's `dvc add`-ed. Nothing in the chain has touched a `.csv.zl` file
   that came from the real recorder yet — every check so far compressed and
   decompressed on the same machine.
5. Once real `.csv.zl` recordings exist and the format is trusted, decide
   whether to add `impress` to `AI`'s `requirements.txt` / CI runner (see
   "deliberately not done" above) — coordinate with the runner's disk budget
   first.
