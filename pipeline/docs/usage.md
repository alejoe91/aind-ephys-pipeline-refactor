# AllenNeuralDynamics/aind-ephys-pipeline-refactor: Usage

## Introduction

aind-ephys-pipeline processes an extracellular electrophysiology session through a series of discrete steps:
job dispatch, preprocessing, spike sorting, postprocessing, curation, visualization, results collection,
quality control and NWB export (see [output.md](output.md) for what each step produces).

Each step is a Nextflow process that runs in its own container, and its code is the step's script in `bin/`
(`bin/<step>.py`). Containerized environments plus the step code in this repository make every run of a given
pipeline version reproducible.

Nextflow runs the key steps (preprocessing, spike sorting, postprocessing, curation, visualization and quality
control) in parallel across independent jobs: *blocks* (Open Ephys *experiments*), *streams* (probes), *groups*
(shanks of multi-shank probes) and optionally *segments* (Open Ephys *recordings*). For example, 3 Neuropixels 2.0
four-shank probes recorded in 3 experiments with 3 recordings each give 3 (blocks) x 3 (segments) x 3 (streams)
x 4 (groups) = 108 jobs. Here *parallel* means independent tasks, scheduled by Nextflow as CPUs and memory allow,
not threads within one task.

### Requirements

- [Nextflow](https://www.nextflow.io/docs/latest/install.html) 25.10.4 or newer (required by the
  [nf-schema](https://nextflow-io.github.io/nf-schema/) plugin that validates the parameters)
- a container runtime: [Docker](https://docs.docker.com/engine/install/) (19.03+ for GPUs), Apptainer or Singularity
- an NVIDIA GPU and driver (`nvidia-smi`) for the GPU sorters (Kilosort2.5, Kilosort4, DARTsort). GPU tasks stop
  with an error if no GPU is visible; there is no CPU fallback.
- optional: a [Figpack](https://figpack.org/) API key, to upload the interactive visualizations (see
  [Figpack](#figpack))

## Input

The input is a **sample sheet** (CSV), given with `--input samplesheet.csv`: one row per session, with its input
type, where it is, the streams to leave out and the interval to work on. A run processes every row, each session
in parallel.

Without a sample sheet the pipeline processes **one session**: the one at `--input_url` (an `s3://` URI or an absolute
path), or else at the `DATA_PATH` environment variable, as in 1.5. Its input type is `--job_dispatch.input` (`aind` by
default), and it is processed whole, with no stream left out. On Code Ocean this is how the run's data asset is read:
mount it as `input`, and Code Ocean passes its S3 location as `--input_url`.

```bash
nextflow run pipeline/main.nf -profile docker --input_url /data/sample.nwb --job_dispatch.input nwb -output-dir results
```

```csv
id,input,path,skip_streams,start,end
ecephys_session,aind,s3://<bucket>/ecephys_<subject>_<date>_<time>,ProbeB;ProbeC,0,600
```

| Column | Required | Description |
| --- | --- | --- |
| `id` | yes | A unique name for the row, without spaces. |
| `input` | yes | `aind`, `spikeglx`, `openephys`, `nwb` or `spikeinterface` (below); rows can mix input types. |
| `path` | yes | The session (below): `s3://` or an absolute path, for NWB also `https://`. |
| `skip_streams` | no | `;`-separated substrings: streams whose name contains one of them are not processed. Empty: every stream. |
| `start` | no | Start of the interval, in seconds from the start of each recording segment, for every stream; empty: from the start. |
| `end` | no | End of the interval, in seconds; empty: to the end. |

| `input` | `path` | Stream names (for `skip_streams`) | How it is read |
| --- | --- | --- | --- |
| `aind` | the session folder (the folder holding `ecephys/` or, older layout, `ecephys_compressed/`; a local folder also needs `ecephys_clipped/`) | the Zarr names in `ecephys_compressed/`, e.g. `experiment1_Record Node 101#Neuropix-PXI-100.ProbeA-AP` | `s3://`: in place on S3; a local folder: staged |
| `spikeglx` | the SpikeGLX run folder (e.g. `…/run_g0`) | e.g. `imec0.ap` | staged |
| `openephys` | the folder holding the `Record Node*` folders (or a folder above it) | `<experiment>_<stream>`, e.g. `experiment1_Record Node 101#Neuropix-PXI-100.ProbeA-AP` | staged |
| `nwb` | the `.nwb` file (HDF5) | the electrical series path with `/` replaced by `-`, e.g. `acquisition-ElectricalSeriesAP` | staged |
| `spikeinterface` | a recording saved by SpikeInterface (`save()` folder, `.json` or `.pkl`), loaded with `si.load`; a folder that does not load is searched for such recordings one level down, each one a block | `stream0` | staged |

- **Job dispatch finds the streams.** `EPHYS_JOBDISPATCH` (a port of
  [aind-ephys-job-dispatch](https://github.com/AllenNeuralDynamics/aind-ephys-job-dispatch)) lists the session's
  streams and keeps the AP streams that have probe information. It leaves out NI-DAQ, LFP and sync streams (AIND:
  `NI-DAQ`, `LFP`, `Rhythm`; SpikeGLX: `nidq`, `lf`, `SYNC`, `obx`; Open Ephys: `NI-DAQ`, `LFP`, `SYNC`, `ADC`; NWB:
  series outside `acquisition/` or below 10 kHz) and the streams matching `skip_streams`.
- **An AIND session on S3 is read in place.** Its Zarr streams (`ecephys/ecephys_compressed/*.zarr`) are listed and
  read by `s3://` URI, and each step reads only the chunks of its stream and interval that it needs. Only the
  session's metadata files are staged. The session follows the AIND layout
  ([aind-file-standards](https://github.com/AllenNeuralDynamics/aind-file-standards/blob/ce0aa517a40064d1ac9764d42c9efe4ae5c61f7b/file_formats/ecephys.md));
  the older layout without `ecephys/` is accepted too.
- **Every other session is staged** (a local AIND folder, SpikeGLX, Open Ephys, NWB): the folder or file is staged as
  `ecephys_data/<name>` into every task that reads raw data (job dispatch, preprocessing, postprocessing,
  visualization, quality control and the NWB steps), and the jobs refer to the data by that path. Locally it is a
  symlink (an `s3://` or `https://` session is first downloaded once to the work directory); on AWS Batch each of
  these tasks copies the whole session (see [Data movement on AWS Batch](#data-movement-on-aws-batch)).
- **The matching LFP stream** is used automatically when it exists (AIND: the sibling `…-LFP.zarr`; SpikeGLX
  `imec<N>.lf`; Open Ephys `…-LFP`).
- **Several sessions per run.** Each row is a session with its own job dispatch, jobs, AIND metadata, quality
  control report, NWB files and provenance. With one row the results are at the top of the results directory; with
  several, each session's are under `<id>/` (see [output.md](output.md#directory-structure)). A session's per-job
  steps start as soon as its job dispatch finishes, and its QC and NWB steps as soon as its own jobs are done; its
  AIND metadata waits for every session's tasks.
- **`spikeinterface` input** covers recordings saved by SpikeInterface only; the other readers of job dispatch's
  `spikeinterface_info` (`reader_type`, `reader_kwargs`, `probe_paths`) are not supported.
- **Metadata.** The session's top-level `*.json` files (`data_description.json`, `subject.json`, ...) are staged
  into the steps that need them: required for AIND, optional for the other input types (any `*.json` next to the
  data). For AIND the session name comes from `data_description.json`, else from the folder name; for the other input
  types from the folder or NWB file name. A `spikeinterface` row has no session metadata.
- The sheet is checked when the pipeline starts (a missing or duplicated `id`, an unknown `input`, a `path` that is
  not `s3://` or absolute, `start` not before `end`): the pipeline stops before running anything. Job dispatch fails
  with a bad-input error (exit code 65) when it finds no stream to process.
- A session with an interval is processed even if the interval is shorter than
  `preprocessing.min_preprocessing_duration`.

An example is in [`pipeline/assets/samplesheet.csv`](../pipeline/assets/samplesheet.csv). Reading from S3 uses the credentials of
the environment the tasks run in (on AWS Batch, the job's IAM role); a public bucket is read anonymously.

### Splitting into jobs

Job dispatch splits each stream into one job per recording segment and shank (channel group, e.g. the four shanks
of an NP2.0 probe), writing a `job_<recording>.json` for each. Every step after job dispatch runs once per job, in
parallel.

| Parameter | Default | Description |
| --- | --- | --- |
| `job_dispatch_split_segments` | `true` | Process each recording segment independently; `false` concatenates the segments. |
| `job_dispatch_split_groups` | `true` | Process electrode groups (e.g. shanks) as separate jobs; `false` combines them. |
| `job_dispatch_timestamps_strategy` | `reset` | Faulty sample timestamps: `skip` the check, `reset` the timestamps of every stream of the session when one stream has faulty timestamps, or `drop` the recording segments with faulty timestamps. |
| `job_dispatch_min_recording_duration` | `-1` | Streams shorter than this (seconds, before the interval is applied) are not processed; `-1` keeps every stream. |

## Running the pipeline

The typical command for running the pipeline is:

```bash
nextflow run pipeline/main.nf -profile docker --input samplesheet.csv -output-dir ./results
```

This launches the pipeline with the `docker` profile (see [Profiles](#profiles)). The following are created in the
launch directory:

```bash
work/                # Nextflow working directory: one folder per task
results/             # Pipeline results (outputDir, see below)
.nextflow.log        # Nextflow log file
```

The results directory is the pipeline's `outputDir` in `nextflow.config`: the `RESULTS_PATH` environment variable
(set by launchers such as Code Ocean), or `-output-dir <dir>` (a local path or an `s3://` URI), which overrides it.
Every published output (see [output.md](output.md)) is copied there, as declared in the `output {}` block of
`main.nf`. With neither, the pipeline stops before running a task. `--outdir` is not used; a launcher that still
passes it is not stopped (`validation.ignoreParams`).

Since `main.nf` is at the repository root, the pipeline can also be run straight from GitHub. Pin a release with
`-r` so that the same code and containers are used every time:

```bash
nextflow run AllenNeuralDynamics/aind-ephys-pipeline-refactor -r <version> -profile docker --input samplesheet.csv
```

Nextflow caches the pipeline code; get the latest version of a branch with
`nextflow pull AllenNeuralDynamics/aind-ephys-pipeline-refactor`.

Add `-resume` to restart a run, reusing the tasks that have already completed. The pipeline keeps the parameter
file it gives to the steps unchanged between runs when the parameters do not change, so `-resume` caches as
expected.

> [!WARNING]
> Don't run two pipelines at the same time on the same work directory if they share a session and every parameter up
> to postprocessing (e.g. two curation variants launched together with `-resume`). Both reuse the same cached
> analyzer, and curation writes its unit labels into it, so one run's published analyzer can end up with the other
> run's labels. On Code Ocean the work directory is shared by every run of the pipeline. Run them one after the
> other (each run overwrites the labels; published results are copies and stay as they were), or give each its own
> work directory with `-w <work dir>/<run name>`, which loses `-resume` for those runs.
>
> Parameters and session metadata can't mix between runs: each task writes its parameters into its own `params.json`,
> each session's metadata files are staged from the session itself, and the session's location is part of job
> dispatch's task hash (what 1.5.3 fixed in aind-ephys-pipeline #185 and #186).

> [!NOTE]
> The parameters are validated against `nextflow_schema.json` when the pipeline starts. If any is invalid, the
> pipeline stops before running a process and lists the invalid parameters.

### Reproducibility

The pipeline version is `manifest.version` in `nextflow.config`. Each module pins its container image (`container`
in its `main.nf`) and `pipeline/modules.json` pins each module to a commit of aind-ephys-modules, so a given pipeline
commit always runs the same images and the same step code. To use another registry, image or tag, set `container`
with a `withName` selector in a `-c` config.

## Profiles

Select the container runtime with `-profile`. It is not detected automatically: always give one of `docker`,
`apptainer` or `singularity`. Tasks run on the machine that runs Nextflow (local executor).

| Profile | Description |
| --- | --- |
| `docker` | Run every task with Docker on the local machine. Public S3 data is read anonymously. |
| `apptainer` | Run every task with Apptainer. Sets `PYTHONNOUSERSITE=1` so user site-packages are not used. |
| `singularity` | Same as `apptainer`, with Singularity. |
| `codeocean` | Code Ocean (AWS Batch), where there is no `envWhitelist`: sets the [Figpack](#figpack) variables in the task environment (`FIGPACK_API_KEY` from the launch environment, `FIGPACK_BUCKET=aind-figpack-client`, `FIGPACK_UPLOAD=1`), as the 1.5 pipeline did. It sets nothing else. |

### Running locally

```bash
nextflow -log ./results/nextflow/nextflow.log \
    run main.nf -profile docker \
    --input samplesheet.csv \
    -output-dir ./results \
    -resume
```

Nextflow only runs as many tasks at once as fit in the machine's CPUs and memory.

## Parameters

Every parameter and its default is in [`pipeline/assets/default_params.json`](../pipeline/assets/default_params.json)
(the layout of the 1.5 pipeline: one section per step, nested), described and validated by
[`pipeline/nextflow_schema.json`](../pipeline/nextflow_schema.json). At start-up every parameter is checked against the
schema (types, allowed values); an unknown parameter, e.g. a typo, stops the pipeline.

- **`--input`**: the sample sheet (see [Input](#input)); or one session with **`--input_url`** (or `DATA_PATH`) and
  **`job_dispatch.input`**;
- **`spikesorting.sorter`**: the spike sorter, `kilosort25`, `kilosort4` (default), `spykingcircus2`, `lupin` or
  `dartsort`. Only its section under `spikesorting` is used;
- **step sections**: `global_job_kwargs` (every step that runs parallel jobs; a step's own `job_kwargs` override them
  key by key), `job_dispatch`, `preprocessing`, `spikesorting.<sorter>`, `postprocessing`, `curation`,
  `visualization`, `quality_control`, `results_collector`, `nwb_ecephys` and `nwb_units`.

Each step receives only its own sections (and `global_job_kwargs` and `logging`) as a `params.json` in its task
directory, so the
task's `params.json` shows every value the step used, and changing one step's parameters reruns only that step and the
ones after it on `-resume`. `provenance.json` records the full set.

A few 1.5 keys are accepted but not used: the sample sheet replaced them (`job_dispatch.input`, `debug`, `streaming`,
...), or the pipeline has no equivalent (`nwb_ecephys.lfp`, the `pipeline_*_path` keys). They are marked
`"hidden": true` in the schema, so a 1.5 parameter file still runs.

### Setting parameters

Later ones win, key by key:

1. the defaults in `pipeline/assets/default_params.json`;
2. a JSON or YAML parameter file, passed with Nextflow's `-params-file`, nested like the defaults. It is **merged over
   the defaults**, so it only needs the values you want to change (a full 1.5 parameter file works too):

   ```json
   {
       "job_dispatch": {"split_groups": false},
       "preprocessing": {"filter_type": "bandpass"}
   }
   ```

   ```bash
   nextflow run pipeline/main.nf -profile docker --input samplesheet.csv -output-dir results -params-file my_params.json
   ```

3. the command line, one value per dotted name:

   ```bash
   --preprocessing.filter_type bandpass
   --spikesorting.sorter kilosort25
   --spikesorting.kilosort4.sorter.batch_size 30000
   ```

   Text is converted to the type in the schema: `true`/`false`, numbers, `null`, lists as comma-separated text
   (`--postprocessing.extensions.quality_metrics.metric_names snr,firing_rate`) and objects as JSON text
   (`--preprocessing.job_kwargs '{"chunk_duration": "2s"}'`). Don't pass an empty value: Nextflow reads `--<name> ''`
   as `true`.

### Logging

Every step logs as the 1.5.3 steps did, set by the `logging` section:

- `logging.package` `logging` (the default): the standard logging module, configured with `logging.logging_cfg`
  (`logging.basicConfig` arguments; default: INFO, message only).
- `logging.package` `log-schema` (Code Ocean's default, `pipeline/assets/codeocean_params.json`): aind log-schema's
  structured records, each with the pipeline name, the acquisition name and the step's process name (e.g.
  `Preprocessing`). The acquisition name is the session's `data_description.json` name, per sample sheet row, else the
  row id (passed to each module as `--acquisition-name`, through `ext.args` in `pipeline/conf/modules.config`);
  `logging.acquisition_name` sets one name for every row. `logging.logging_cfg` is used only when it is a
  `logging.config.dictConfig` (it has `version`); otherwise log-schema's default configuration.

Each step logs a `stage_start` event when it starts, then `stage_complete`, or `stage_error` with the traceback when it
fails (`setup_logging` and `run` in `bin/utils.py`).

### Code Ocean App Panel

Code Ocean passes only the parameters of its App Panel, [`.codeocean/app-panel.json`](../.codeocean/app-panel.json).
It is generated from the schema and the defaults, with the Code Ocean overrides of
[`pipeline/assets/codeocean_params.json`](../pipeline/assets/codeocean_params.json) (e.g. `job_dispatch.timestamps_strategy
drop`) as its field defaults: Code Ocean passes every field, so these are its defaults. Every override needs a panel
field, or the build fails. There is one field per value named by its dotted path (e.g.
`postprocessing.extensions.correlograms.window_ms`), grouped in sections: one per top-level section of the
parameters, one per sorter, and "Pipeline options" (sorter, input format, sample sheet) first. Objects that are empty by default, such as a step's `job_kwargs`
or `postprocessing.extensions.amplitude_scalings`, are one JSON field. Keys with no default (e.g. optional metric
parameters), empty-text defaults and hidden keys are not in the panel: set them with a parameter file. The session is
the data asset mounted as `input` (passed as `--input_url`), in the format chosen in the `job_dispatch.input` field,
unless the `input` field (default `null`) is set to a sample sheet CSV, e.g. one in an attached data asset. After changing
the schema, the defaults or the Code Ocean overrides, regenerate it (CI fails when it is out of date):

```bash
python tests/build_app_panel.py
```

### Postprocessing extensions

`postprocessing.extensions` holds the SpikeInterface extensions to compute, each with its parameters (an empty object:
SpikeInterface's defaults). An extension set to `null` is not computed; `random_spikes` and `templates` are required.
For example, this skips the principal components and the spike locations:

```json
{
    "postprocessing": {"extensions": {"principal_components": null, "spike_locations": null}}
}
```

Curation relies on the `quality_metrics` and `template_metrics` extensions; without them it is skipped.

### A faster run

To trade some outputs for speed (what the removed `--runmode fast` did), skip motion estimation, the LFP export, and
the principal components and spike locations, in a parameter file:

```json
{
    "preprocessing": {"motion_correction": {"compute": false}},
    "nwb_ecephys": {"write_lfp": false},
    "postprocessing": {"extensions": {"principal_components": null, "spike_locations": null}}
}
```

### Most-used parameters

| Parameter | Default | Description |
| --- | --- | --- |
| `preprocessing.filter_type` | `highpass` | `highpass` or `bandpass` (cutoffs in `preprocessing.default_preprocessing_pipeline`). |
| `preprocessing.denoising_strategy` | `cmr` | `cmr` (common median reference) or `destripe` (highpass spatial filter). |
| `preprocessing.remove_out_channels` / `.remove_bad_channels` | `true` / `true` | Remove channels outside the brain / dead and noisy channels. |
| `preprocessing.max_bad_channel_fraction` | `0.5` | Skip the recording if more than this fraction of channels is bad. |
| `preprocessing.min_preprocessing_duration` | `120` | Recordings shorter than this (seconds) are skipped. |
| `preprocessing.motion_correction.compute` / `.apply` | `true` / `false` | Estimate motion (always saved) / interpolate the traces with it. |
| `preprocessing.motion_correction.preset` | `dredge_fast` | Motion preset: `dredge`, `dredge_fast`, `nonrigid_accurate`, `nonrigid_fast_and_accurate`, `rigid_fast`, `kilosort_like`. |
| `preprocessing.custom_preprocessing_pipeline` | `null` | SpikeInterface preprocessing steps, applied in the given order instead of the default pipeline. |
| `spikesorting.<sorter>.skip_motion_correction` | `false` | Turn off the sorter's own motion correction. |
| `spikesorting.<sorter>.raise_if_fails` | `true` | A failed sort fails its task; `false` skips the job instead (the task's sorted folder holds the sorter log and `error.txt`; not published). |
| `spikesorting.<sorter>.sorter.*` | see the defaults | The sorter's own parameters, passed to `run_sorter` as they are. |
| `postprocessing.use_motion_corrected` | `false` | Apply the estimated motion before computing the extensions. |
| `postprocessing.duplicate_threshold` | `0.9` | Template similarity above which units are duplicates (the unit with fewer spikes is removed). |
| `postprocessing.sparsity.radius_um` | `100` | Radius of the channels kept for each unit. |
| `curation.qc_thresholds` | `rp_contamination < 0.5`, `presence_ratio > 0.8`, `amplitude_cutoff < 0.1` | Thresholds for the `default_qc` unit label. |
| `curation.noise_strategy` | `bombcell+unitrefine` | How noise units are classified (Bombcell, UnitRefine). |
| `nwb_ecephys.backend` | `zarr` | NWB backend: `zarr` or `hdf5`. |
| `nwb_ecephys.write_lfp` / `.write_raw` | `true` / `false` | Write the LFP / raw `ElectricalSeries` (raw data greatly increases the file size). |

A full example:

```bash
nextflow run pipeline/main.nf -profile docker \
    --input samplesheet.csv \
    -output-dir results \
    --spikesorting.sorter kilosort4 \
    --job_dispatch.split_groups false \
    --preprocessing.motion_correction.preset nonrigid_fast_and_accurate \
    --nwb_ecephys.write_lfp false
```

## Compute resources

Each process has exactly one label, defined in [`pipeline/conf/base.config`](../pipeline/conf/base.config), which sets all of
its compute. Memory and time grow with the attempt number:

| Label | CPUs | Memory (x attempt) | Time (x attempt) | GPU | Processes |
| --- | --- | --- | --- | --- | --- |
| `process_single` | 1 | 8 GB | 12 h | no | `EPHYS_PROVENANCE`, `EPHYS_JOBDISPATCH`, `EPHYS_METADATA`, `EPHYS_CURATION`, `EPHYS_VISUALIZATION`, `EPHYS_QCCOLLECTOR` |
| `process_single_memory` | 1 | 16 GB | 12 h | no | `NWB_UNITS` |
| `process_low` | 4 | 32 GB | 12 h | no | `NWB_ECEPHYS` |
| `process_medium` | 8 | 64 GB | 12 h | no | `EPHYS_QUALITYCONTROL` (its saturation check reads each job's whole raw recording) |
| `process_high` | 16 | 64 GB | 12 h | no | `EPHYS_PREPROCESSING`, `SPYKINGCIRCUS2_SPIKESORT`, `LUPIN_SPIKESORT`, `EPHYS_POSTPROCESSING`, `NWB_LFP` (one per stream) |
| `process_gpu` | 8 | 30 GB | 24 h | 1 | `KILOSORT25_SPIKESORT`, `KILOSORT4_SPIKESORT`, `DARTSORT_SPIKESORT` |

The sizes come from a full-session run on AWS Batch (two 125-minute Neuropixels streams sorted with Kilosort4): each
step has the smallest label that holds its measured peak memory with room to spare. On AWS Batch, CPUs are a share (a
task may use idle cores of its instance) while memory is a hard limit, so memory decides which instance a task fits on.

- **GPU isolation**: only `process_gpu` tasks get access to a GPU (`--gpus` with Docker, `--nv` with
  Apptainer/Singularity, and `accelerator = 1`, which makes AWS Batch attach one GPU to the job). Before the task
  runs, an `nvidia-smi` check stops it if no GPU is visible (on the host locally, inside the container on AWS
  Batch; skipped where `nvidia-smi` is not installed).
  Tasks with the other labels start without GPU access.
- **Shared memory**: with Docker and on AWS Batch every task gets a 16 GB `/dev/shm` and `--memory-swappiness 20`
  (`containerOptions` in `conf/base.config`); SpikeInterface's multiprocessing needs more than Docker's 64 MB
  default. AWS Batch reads them from `containerOptions`, not `docker.runOptions`.
- **Retries**: every step turns its failure into an exit code (`bin/utils.py`) that tells Nextflow whether a
  retry can help; retried tasks get more memory and time, up to 3 retries (`conf/base.config`):

  | Exit code | Meaning | What happens |
  | --- | --- | --- |
  | 137 | out of memory (the kernel's kill, or a Python `MemoryError`) | retried |
  | 130-145 (not 135) | killed by a signal, e.g. 143 time limit | retried |
  | 75 | transient S3 / network error (throttling, connection reset, 5xx) | retried; each S3 opening is first retried in the step itself, with backoff |
  | none (`Integer.MAX_VALUE`) | the whole container or host was killed (AWS Batch out-of-memory kill, Spot reclaim) | retried |
  | 104, 175-177 | (nf-core defaults) | retried |
  | 135 | bus error: `/dev/shm` too small | not retried |
  | 65 | bad input (e.g. not an AP stream, a stream or series that does not exist, no probe information) | not retried |
  | 1 | anything else (a bug) | not retried |
  | 125, or AWS Batch "CannotPullContainerError" | the container image cannot be pulled | the pipeline stops at once |

  A failure that is not retried lets the running tasks finish, then stops the pipeline. The task's `.command.err`
  ends with a one-line summary, e.g. `ERROR (out of memory, exit code 137): MemoryError: ...`. A sorting failure fails its
  task, unless `spikesorting.<sorter>.raise_if_fails` is `false`. Steps that carry on when one recording fails still do so for
  genuine failures, but out-of-memory and S3 errors always fail the task, so a retry can fix them instead of leaving partial results.

Each step that runs parallel jobs gets its task's CPUs as `--n-jobs ${task.cpus}` and runs that many, with the
`global_job_kwargs_*` settings (chunk duration `1s`, no progress bar, `forkserver` start method).

### Data movement on AWS Batch

On AWS Batch every task is a separate job and Nextflow copies its staged inputs from the S3 work directory into it.
The pipeline keeps that copying to what each task needs:

- **Zarr data is read in place, never staged.** The raw streams of an AIND session on S3, each job's analyzer and
  the LFP are passed to the steps by their location (an `s3://` URI on AWS Batch), and SpikeInterface reads only the
  chunks a step touches. Curation, visualization, QC and NWB units no longer copy whole analyzers.
- **Any other session is copied into every task that reads raw data** (a local AIND folder, SpikeGLX, Open Ephys,
  NWB): job dispatch, preprocessing, postprocessing, visualization, quality control, `NWB_LFP`, `NWB_ECEPHYS` and
  `NWB_UNITS` each get the whole session as `ecephys_data/<name>`, so these tasks need disk space for it. To avoid the
  copies, upload an AIND session to S3, where it is read in place.
- **Small files are staged** (job descriptions, preprocessed recording descriptions, unit labels, data-process
  records), joined per job by `meta`. Only spike sorting and postprocessing receive the preprocessed traces, which
  they read in full.
- **Results are published as each task finishes** by the workflow outputs, not copied through a final collector;
  per-job steps run as soon as their job's inputs exist, and the session-level steps (AIND metadata, QC collection,
  NWB) receive only small files and the data they write.

## Custom configuration

Instead of editing `nextflow.config` or `conf/base.config`, put your own settings in a separate Nextflow config file
and pass it with `-c`. It is applied on top of the pipeline configuration, so it only needs your overrides:

```groovy
// site.config
process {
    withName: 'EPHYS_POSTPROCESSING' {      // one process
        memory = { 128.GB * task.attempt }
    }
    withLabel: 'process_gpu' {              // every process of a size
        memory = { 96.GB * task.attempt }
    }
}
```

```bash
nextflow run pipeline/main.nf -profile apptainer -c site.config ...
```

Pipeline and step parameters can also be set in such a file (e.g. `params.spikesorting.sorter = 'spykingcircus2'`).

### Figpack

The visualization step can upload interactive visualizations to [Figpack](https://figpack.org/). Request an API key
on figpack.org and set:

```bash
export FIGPACK_API_KEY="your-api-key"
export FIGPACK_UPLOAD=1
# optional: your own bucket, created in the Buckets section of the Figpack web interface
export FIGPACK_BUCKET="your-bucket"
```

These variables are passed to the containers (Docker, Apptainer and Singularity `envWhitelist`).

### Modules and container images

The step modules (`pipeline/modules/aind/<tool>/<step>/`) and the `SPIKESORT` subworkflow
(`pipeline/subworkflows/aind/spikesort/`) are installed from
[aind-ephys-modules](https://github.com/AllenNeuralDynamics/aind-ephys-modules) with nf-core tools, pinned to a commit
in `pipeline/modules.json`. Don't edit them here: change them in aind-ephys-modules, then update them (from the
repository root, so that nf-core doesn't read `pipeline/nextflow.config`):

```bash
nf-core modules update --all --no-preview --dir pipeline
nf-core subworkflows update --all --no-preview --dir pipeline
python tests/sync_module_bin.py
```

The pre-commit hooks run these on every commit, and CI (`.github/workflows/modules.yml`) fails when the modules are
behind the main branch of aind-ephys-modules.

The step scripts live in the modules, as module binaries (`resources/usr/bin/`). Nextflow stages those only with a
local or shared work directory, or with Wave, not on Code Ocean (AWS Batch with an S3 work directory), so
`pipeline/bin/` holds a copy of them, written by `tests/sync_module_bin.py`: don't edit it either. Only
`EPHYS_PROVENANCE` is a local module (`pipeline/modules/local/ephys/provenance`).

The five images are published as `ghcr.io/allenneuraldynamics/<image>:<tag>` and built from `environment/` in
[aind-ephys-pipeline](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline). Each module's `environment.yml`
lists the Python packages its image adds to its base image.

| Image | Used by |
| --- | --- |
| `aind-ephys-pipeline-base` | all `EPHYS_*` processes, `SPYKINGCIRCUS2_SPIKESORT`, `LUPIN_SPIKESORT` |
| `aind-ephys-spikesort-kilosort25` | `KILOSORT25_SPIKESORT` |
| `aind-ephys-spikesort-kilosort4` | `KILOSORT4_SPIKESORT` |
| `aind-ephys-spikesort-dartsort` | `DARTSORT_SPIKESORT` |
| `aind-ephys-pipeline-nwb` | `NWB_LFP`, `NWB_ECEPHYS`, `NWB_UNITS` |

## Updating or customizing a step

Each step runs its script, called by name in its module (the module's `resources/usr/bin/`, copied to `bin/`; see
[Modules and container images](#modules-and-container-images)). The module declares every input,
Nextflow stages it into the task directory under its own name (the session's metadata files in `ecephys_session`, a
staged raw session in `ecephys_data`), and the module passes it to the script as an argument, e.g.

```bash
postprocessing.py \
    --session ecephys_session \
    --job job_1.json \
    --preprocessed preprocessed_<recording> preprocessed_<recording>.json \
    --binary binary_<recording>.json \
    --motion motion_<recording> \
    --spikesorted spikesorted_<recording> \
    --n-jobs 16 \
    --pipeline-url https://github.com/AllenNeuralDynamics/aind-ephys-pipeline-refactor \
    --pipeline-version '1.5.3' \
    --params params.json
```

`--n-jobs` is the task's CPUs (`task.cpus`); `--pipeline-url` and `--pipeline-version` (`manifest.homePage`,
`manifest.version`) are recorded as the code URL and version of the step's processing metadata. `--params` is the
step's parameters: the workflow passes each module its sections (`stepParams` in `subworkflows/local/utils_nfcore_aind_ephys_pipeline`), the module
writes them to `params.json`, and the script reads them as the 1.5 step code did (`params["postprocessing"]`,
`params["global_job_kwargs"]`). To add a parameter, add it with its default to `assets/default_params.json`, describe
it in `nextflow_schema.json`, read it in the script and regenerate the App Panel (`python tests/build_app_panel.py`).

The script writes its outputs into the task directory under their usual names (`postprocessed_<recording>.zarr`,
`data_process_postprocessing_<recording>.json`, ...), which the module declares as named outputs: one item per job with everything the
following steps read. Per-job steps carry a `meta` map, built from the job files that job dispatch writes (`id`: the
recording, which names every published output; `row`: the sample sheet row; `segment` and `shank`, null when not
split; `row_jobs`: the row's number of jobs;
`status`: `ok`, or `skipped` when preprocessing or sorting skipped the job). The workflow decides by `meta.status`
(e.g. only successful sorts are published); a skipped job still goes through every step, whose scripts write
placeholder outputs for it.
The workflow keeps one lane per job, extended by each step's item (joined by `meta`), so each task receives only its
own recording's files.

To support another input format, add a branch for it to `job_dispatch.py` (in the `ephys/jobdispatch` module of
aind-ephys-modules) that finds its AP streams (and LFP streams) and reads them with SpikeInterface, add the format to
its `--input` choices and to `assets/schema_input.json` here, and add the packages the reader needs to the base and
NWB images, which read the raw data.

### Adding a spike sorter

A template repository for new sorters is available at
[aind-ephys-spikesort-template](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-template). To add one:

1. Create a repository from the template. Its `run_capsule.py` becomes the module script
   `spikesort_newsorter.py`, with its inputs as arguments and its parameters read from `--params` like the other
   sorter scripts (see above).
2. If the sorter needs packages that are not in an existing image, build and publish an image for it.
3. In aind-ephys-modules, add a module `modules/aind/newsorter/spikesort/` (the script in `resources/usr/bin/`), using
   an existing sorter module as a template (`process_gpu` label if it needs a GPU, otherwise the CPU label of its
   size, e.g. `process_high`), and a branch for it to the `spikesort` subworkflow.
4. Here, update the `SPIKESORT` subworkflow (`nf-core subworkflows update --all --dir pipeline`, which installs the
   new module) and copy the script to `bin/` (`python tests/sync_module_bin.py`).
5. Register it: add `newsorter` to the allowed values of `spikesorting.sorter` in `nextflow_schema.json`, describe
   its section `spikesorting.newsorter` there, add its defaults to `assets/default_params.json` and regenerate the App
   Panel. Its label sets its CPUs and memory
   (`conf/base.config`); a size no label has needs a new label there.
6. Run it with `--spikesorting.sorter newsorter`.

## Troubleshooting

### `ERROR ~ Script compilation failed`

The pipeline targets Nextflow 25.10.4 and newer. It is written in the [strict syntax](https://docs.seqera.io/nextflow/strict-syntax)
and also parses with the default (v1) parser of Nextflow 25.10, so neither `NXF_SYNTAX_PARSER=v1` nor `=v2` is needed.
If you see this error, check that you are running the current version of the pipeline with Nextflow 25.10.4 or newer.

### `ERROR: <PROCESS> needs an NVIDIA GPU ... but none is visible`

A GPU sorter (Kilosort2.5, Kilosort4, DARTsort) ran on a host without a visible GPU. Use a GPU machine or choose
a CPU sorter (`--spikesorting.sorter spykingcircus2` or `lupin`).

### `OSError: Unable to synchronously open file`

This can happen with NWB HDF5 input on a filesystem that does not support file locking, such as NFS. Set the environment variable `HDF5_USE_FILE_LOCKING=FALSE`; it is passed to Apptainer and
Singularity containers.

### NUMBA cache issue: `RuntimeError: cannot cache function`

The curation step may fail because NUMBA cannot cache compiled functions where the Python environment is installed,
e.g. in a read-only Apptainer/Singularity image. Create a folder you can write to and point `NUMBA_CACHE_DIR` to it
(add `export NUMBA_CACHE_DIR=/path/to/your/cache/dir` to your `.bashrc` to make it persistent). The variable is
passed to Apptainer and Singularity containers.

### `OSError: Read-only file system`

The curation and visualization steps may fail for similar caching reasons. Bind your home directory into the
container with a config file of your own (use `singularity.runOptions` with `-profile singularity`):

```groovy
// my.config
apptainer.runOptions = "--bind \$HOME:\$HOME"
```

```bash
nextflow run pipeline/main.nf -profile apptainer -c my.config ...
```

The permission errors above should not occur with the current containers, which do not run as root (see
[#103](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline/pull/103) and
[#104](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline/pull/104)).
