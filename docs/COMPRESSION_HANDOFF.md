# Compression pipeline: handoff

**Description.** Wires [impress](https://github.com/maxmaster55/impress)
(OpenZL-based compression: C++/C/Python/CLI) into the motor-data pipeline so
recordings are compressed on the RPi before they leave it, and decompressed
wherever they're read back — the GUI's download path and, eventually, the AI
repo's training data path. Written 2026-08-24.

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

Both are **local commits, not pushed** — nothing has left this machine.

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
- **`AI` repo** — untouched, because a collaborator is actively pushing to
  `new_pipeline` right now (see below); editing it live risked colliding
  with in-progress work. The integration point, for whoever picks this up:
  - `data/README.md` documents recordings as `.csv.gz`, decompressed by
    pandas automatically on extension. Switching the *source* format to
    impress (`.csv.zl`) means pandas' automatic decompression no longer
    applies — `.zl` isn't a format pandas knows. The load path (wherever
    `load_file` / `pd.read_csv` is called against `data/rig/**/*.csv.gz` —
    grep `host_pipeline/` and `MLops/` on `new_pipeline` for `load_file` and
    `read_csv`) needs an explicit `impress_decompress_file` (or the
    `impress-compress decompress` CLI, or the Python package —
    `pip install -e .` against `~/data/proj/impress`) step before the
    pandas read, OR the raw recordings need to be gzip'd *again* downstream
    of impress for now, which defeats the purpose and isn't recommended.
  - Simplest sequencing that avoids fighting the collaborator's branch: land
    the recorder + GUI changes above (this session's work) and get them
    live first, so `.csv.zl` starts accumulating on the data server
    alongside old `.csv.gz`. The AI-repo change can follow as its own
    PR against `new_pipeline` once things have settled, handling both
    extensions during the transition (existing `.csv.gz` recordings don't
    need to be reprocessed).

## Live collaborator — check before touching `AI`

`new_pipeline` had three commits today (2026-08-24) from `abdelrahmankhaled14`,
the most recent about an hour before this doc was written — mid-fix on a CI
disk-space failure and a stale-cache bug that silently undercounted
recordings (42 vs the correct 75). Re-check `git log origin/new_pipeline`
before doing anything there; this session did not push or branch from it.

## What's actually next

1. Get a QNX SDP environment set up (or ask whoever has one) to build-verify
   `motor-recorder`'s change, and a Qt6 ≥ 6.5 environment for
   `motor_recorder_gui`'s.
2. Decide whether to push the two local commits (`motor-recorder` `a511378`,
   `data_collection` `4129b9b`) — not done automatically; needs an explicit
   go-ahead per session, since both are shared repos.
3. Add the `impress` Yocto recipe (see above) so the recorder change actually
   ships in an image build.
4. On-hardware test: record something small, confirm `<name>.csv.zl` lands
   on the data server, confirm the GUI downloads and decompresses it back to
   an identical CSV.
5. Once stable, open the `AI`-repo change against `new_pipeline` (coordinate
   with the collaborator above) to read `.csv.zl` alongside `.csv.gz`.
