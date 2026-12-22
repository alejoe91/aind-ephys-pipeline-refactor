# AllenNeuralDynamics/aind-ephys-pipeline-refactor: Changelog

All notable changes to the pipeline are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased]

Alignment with the 1.5.3 pipeline: one sample sheet row per session, the job dispatch step is back, and the step code
is rebased on the 1.5.3 step pins.

### Modules from aind-ephys-modules

- The step modules and the `SPIKESORT` subworkflow are installed from
  [aind-ephys-modules](https://github.com/AllenNeuralDynamics/aind-ephys-modules) with nf-core tools
  (`pipeline/modules/aind/`, `pipeline/subworkflows/aind/`, pinned in `pipeline/modules.json`) instead of
  `modules/local` and `subworkflows/local/spikesort`. Only `EPHYS_PROVENANCE` stays local.
- `EPHYS_JOB_DISPATCH` is renamed `EPHYS_JOBDISPATCH` (nf-core's process naming): update `withName` selectors in
  custom configs.
- Each module pins its own container image; the `CONTAINERS` section of `nextflow.config` is gone. The images are
  built from `environment/` in aind-ephys-pipeline; their Dockerfiles and package locks (`modules/local/<tool>/`) are
  removed. Each module's `environment.yml` lists the packages its image adds to its base image.
- The step scripts are the modules' scripts: `pipeline/bin/` is a copy of them, written by `tests/sync_module_bin.py`
  (module binaries aren't staged on AWS Batch with an S3 work directory, i.e. Code Ocean).
- The modules emit their package versions in the `versions` topic and accept `ext.args` and `ext.when`.
- Pre-commit hooks update the modules (`nf-core modules update --all`, `nf-core subworkflows update --all`) and
  `pipeline/bin/` on every commit; CI (`.github/workflows/modules.yml`) fails when they are behind aind-ephys-modules.

### Parameters: the 1.5 layout is back

The flat, prefixed parameters (`kilosort4_batch_size`, `preprocessing_filter_type`, ...) mentioned below are replaced
by the 1.5 parameters, nested by step. The flat names below are those of the earlier refactor.

- The pipeline's Nextflow files are in `pipeline/` (Code Ocean's layout): run `nextflow run pipeline/main.nf`.
- Every parameter and its default is in `pipeline/assets/default_params.json` (the 1.5.3 `default_params.json`, all
  ~380 values instead of 86), described and validated by `pipeline/nextflow_schema.json` (the 1.5.3
  `default_params_schema.json`, plus `input` and `input_url`). A 1.5 parameter file runs as it is.
- `pipeline_version` (`1.5.0`) is validated as in 1.5: a parameter file must give a `1.5.x` version, and a release
  that breaks the parameters changes the pattern and the default together. It is not in the App Panel.
- The Code Ocean App Panel has an optional `input` field (sample sheet CSV, default `null`).
- Code Ocean overrides of the defaults are in `pipeline/assets/codeocean_params.json` (as `params_co.json` in 1.5):
  `job_dispatch.timestamps_strategy` `drop`, `job_dispatch.min_recording_duration` 300. They are the App Panel's field
  defaults.
- `min_drift_channels` is 64 for every sorter, also when a parameter file leaves it out (the step scripts fell back
  to 96).
- The schema's defaults match `default_params.json` (`logging.logging_cfg` and three `spikesorting.spykingcircus2` values
  differed).
- Logging as in 1.5.3: every step gets the `logging` section. `logging.package` `logging` configures the standard
  logging module with `logging_cfg`; `log-schema` (Code Ocean's default, in `codeocean_params.json`) writes aind
  log-schema's structured records with the pipeline, acquisition and process names. The acquisition name is the
  session's `data_description.json` name per sample sheet row (`meta.acquisition`, passed as `--acquisition-name` through `ext.args` in `conf/modules.config`),
  else the row id. Every step logs `stage_start`, then `stage_complete` or `stage_error`. The QC collector now gets a
  `params.json` too. `bin/exit_codes.py` is renamed `bin/utils.py`, which also holds the logging setup.
- aind-ephys-pipeline #185 and #186 (1.5.3: another session's metadata, or another run's parameters, reused on Code
  Ocean) don't apply: each task writes its own `params.json`, and each session's metadata is staged from the session.
- Set a value with its dotted name (`--preprocessing.filter_type bandpass`,
  `--spikesorting.kilosort4.sorter.batch_size 30000`) or with a nested `-params-file`, both merged over the defaults
  key by key. Text values are converted to the schema's types (lists as comma-separated text, objects as JSON text).
- The sorter is `spikesorting.sorter` (`--spikesorting.sorter kilosort25`); `--sorter` is gone.
- Each step gets its own sections (and `global_job_kwargs`) as a `params.json` in its task directory, read by its
  script as the 1.5 step code did, instead of one flag per value; only those sections are in the task's hash, so
  changing a step's parameters reruns only that step and the ones after it on `-resume`. `provenance.json` records
  every parameter.
- The steps read again every value of their section that the refactor had hard-coded or left to the library: the
  default preprocessing pipeline settings and `custom_preprocessing_pipeline`, the whole `sorter` section of each
  sorter (passed to `run_sorter`), every postprocessing extension and metric parameter, the Bombcell thresholds, the
  visualization settings and `results_collector.process_name`. With the defaults the values are the ones used before,
  except DARTsort, which gets `matching_threshold` 6.0, `initial_threshold` 9.0, `subsampling_presence` 0.025 and
  `postprocessing: agglomerate_and_clean` from the 1.5 defaults instead of DARTsort's own.
- `postprocessing.extensions` is the 1.5 dict again: an extension set to `null` is not computed (replaces
  `postprocessing_extensions`).
- Keys of the 1.5 parameters that this pipeline does not use (`job_dispatch.debug`, `streaming`, ...: the sample
  sheet replaced them; `logging`; `nwb_ecephys.lfp`; the `pipeline_*_path` keys) are accepted and ignored,
  marked `"hidden": true` in the schema.
- `spikesorting.dartsort.tmpdir_parent` defaults to `scratch` (the task's own folder), as below.
- `curation.slay` uses SpikeInterface's step and parameter names: `template_similarity.template_diff_thresh` (was
  `templates_diff`) and `slay_score` (was `slay`). The old names did not match `compute_merge_unit_groups`' steps, so
  they were ignored, in 1.5.3 too, and SpikeInterface's defaults applied (0.25 and 0.5). The pipeline's values now
  apply: template difference below 0.35 and SLAy score above 0.4, so SLAy suggests more merges. A parameter file
  with the old names fails validation.
- The Code Ocean App Panel, `.codeocean/app-panel.json`, is generated from the schema and the defaults by
  `tests/build_app_panel.py` (one field per value, named by its dotted path); CI checks it is up to date.
  `tests/export_default_params.py` is removed: `tests/check_*_params.py` read `pipeline/assets/default_params.json`.

### Changed

- The sample sheet has one row per session: `id,input,path,skip_streams,start,end` (`assets/schema_input.json`).
  `input` is `aind`, `spikeglx`, `openephys` or `nwb`; `path` is the session folder (`s3://` or an absolute path) or
  the `.nwb` file; `skip_streams` is a `;`-separated list of substrings, and streams whose name contains one of them
  are not processed; `start` / `end` (seconds) apply to every stream.
- Several sessions per run: every row is processed, each with its own job dispatch, AIND metadata, QC report, NWB
  files and provenance (the session-level steps grouped per row). With several rows each session's results are
  under `<outputDir>/<id>/`; with one row the layout is unchanged.
- `input` `spikeinterface`: a recording saved by SpikeInterface, loaded with `si.load` (job dispatch's
  `reader_type: spikeinterface`; the other `spikeinterface_info` readers are not ported).
- `NWB_LFP` runs once per stream (job dispatch's jobs grouped by stream), so the probes' LFP is computed in
  parallel.
- Job dispatch (`EPHYS_JOB_DISPATCH`, `bin/job_dispatch.py`, a port of aind-ephys-job-dispatch) replaces the per-row
  planner: once per session, it finds the AP streams and their LFP streams, leaves out NI-DAQ, LFP and sync streams,
  the `skip_streams` matches and the streams without a probe, applies the interval, the timestamps strategy and
  `job_dispatch_min_recording_duration`, and writes one `job_<recording>.json` per segment and shank.
- An AIND session on `s3://` is read in place: its Zarr streams are listed and read by URI, and only its metadata
  JSON files are staged. Every other session (a local AIND folder, SpikeGLX, Open Ephys, NWB) is staged as
  `ecephys_data/<name>` into every task that reads raw data: job dispatch, preprocessing, postprocessing,
  visualization, quality control, `NWB_LFP`, `NWB_ECEPHYS` and `NWB_UNITS` (a symlink locally, a copy on AWS Batch).
- `preprocessing_split_segments` / `preprocessing_split_groups` / `preprocessing_skip_timestamps_check` are now
  `job_dispatch_split_segments`, `job_dispatch_split_groups` and `job_dispatch_timestamps_strategy` (`skip`, `reset`
  or `drop`; default `reset`), plus `job_dispatch_min_recording_duration` (default `-1`: keep every recording).
- New parameters: `global_job_kwargs_chunk_duration` (`1s`), `global_job_kwargs_progress_bar` (`false`) and
  `global_job_kwargs_mp_context` (`forkserver`), passed to every step that runs parallel jobs; per sorter
  `<sorter>_skip_motion_correction`, `<sorter>_min_drift_channels` and `<sorter>_raise_if_fails` (`true`; `false`
  skips a job whose sort failed), and `dartsort_use_preprocessing_motion` (`true`); `preprocessing_artifacts_*`
  (artifact removal, by default saturation detection); `quality_control_compute_event_metrics` (`true`) and
  `quality_control_min_duration_allow_failed` (300 s).
- `<sorter>_min_drift_channels` is 64 for every sorter (was 96 for Kilosort4 and Kilosort2.5).
- The step code is rebased on the 1.5.3 step pins: DARTsort no longer forces `matching_threshold` 8.0 and
  `subsampling_presence` 0.1 and receives the preprocessing motion (`si_motion`); every step uses the `forkserver`
  start method by default; postprocessing has the 1.5.3 motion logic; quality control has the 1.5.3 fixes; the NWB
  units have sparse waveforms and column descriptions.
- Curation writes the unit labels (`default_qc`, `unitrefine_*`, `bombcell_label`, `decoder_*`) into the analyzer in
  place, and `postprocessed/<recording>.zarr` is published from curation's output, so it carries them. The analyzers
  of skipped jobs are no longer published.
- Provenance: the `Code` of every data process in `processing.json` records the pipeline version, and
  `provenance.json` adds `pipeline_commit`, `pipeline_revision` and `container_tag`.
- `manifest.version` is 1.5.3, the tag of the container images.
- New `codeocean` profile: only the Figpack environment (`FIGPACK_API_KEY`, `FIGPACK_BUCKET`, `FIGPACK_UPLOAD`) for
  AWS Batch, which has no `envWhitelist`, as in the 1.5 pipeline.
- A failed copy of an analyzer to `postprocessed/` no longer stops the run (`ignoreErrors` on that output in
  `main.nf`). Nextflow retries a failed folder copy by deleting the half-copied folder first, and Code Ocean's results
  bucket does not allow deletes, so one failed object copy aborted every running task. The failure is now logged
  ("Failed to publish file") and that probe's published analyzer is incomplete; the later steps read the analyzer
  from the work directory and are unaffected.
- Postprocessing computes the principal components on their own, with one job and one math-library thread
  (`bin/postprocessing.py`). With several jobs, SpikeInterface 0.105.4 starts a new pool of worker processes for
  every unit, which took 13 of postprocessing's 45 minutes on a 626-unit probe; one job gives identical results and
  was 6.7x faster in a local benchmark. Its time is logged as `TIME principal_components`.
- Every script logs the CPU it used, at the end of its log: `TIME cpu: <core-s> over <s> = <cores> cores on average
  of <task CPUs> requested` (`utils.run` in `bin/utils.py`). It is read from the container's own CPU counter
  (cgroup), so it includes the worker processes that SpikeInterface starts with `mp_context` `forkserver`, which
  Nextflow's `%cpu` (trace, report) misses: for preprocessing, postprocessing, the NWB steps, QC and the CPU sorters,
  `%cpu` understates the CPU used.

### Removed

- The Zarr conversion: `EPHYS_CONVERT`, `bin/convert_to_zarr.py` and the `raw/` folder of the results.
- The per-row planner: `EPHYS_PLAN`, `bin/plan_jobs.py` and `bin/recording_jobs.py`.
- The sample sheet columns `format` (now `input`) and `stream` (now `skip_streams`).
- `preprocessing_motion_win_step_norm` and `preprocessing_motion_win_scale_norm`.

### Added

- One session without a sample sheet: `--input` is optional. Without it, the session at `--input_url` (an `s3://` URI
  or an absolute path) or else at the `DATA_PATH` environment variable is processed, in the format
  `job_dispatch.input` (visible and used again, `aind` by default). On Code Ocean the data asset is mounted as `input`
  and its S3 location arrives as `--input_url`. The App Panel has no sample sheet field anymore, and
  `job_dispatch.input` is its second field.

### Fixed

- Curation reported any failure to open an analyzer as "Spike sorting failed" and went on. It now skips a job only
  when postprocessing left its placeholder (`placeholder.npy`, a failed sort); any other failure fails the task.
- Local runs (Docker, Apptainer): curation skipped every recording ("Spike sorting failed") and wrote no `curated/`.
  It opens each analyzer in place, from another task's work folder, which its container did not mount. A local work
  directory is now mounted whole into every task (`conf/base.config`); QC, visualization and NWB units saw it only
  because their other inputs happened to span it. On AWS Batch the analyzers are `s3://` URIs, unchanged.
- Postprocessing crashed on NWB input (`No such file or directory: 'ecephys_session'`): no metadata files are staged
  for it, so the folder does not exist.

## [Unreleased]

Refactor of the pipeline into the nf-core layout: how the pipeline is laid out, configured and run has changed.

### Changed

- The pipeline follows the [nf-core](https://nf-co.re/) layout at the repository root: `main.nf`, `nextflow.config`,
  `nextflow_schema.json`, `conf/base.config`, `workflows/aind_ephys.nf`, `subworkflows/local/spikesort` and one
  process per `modules/local/<tool>/<step>/main.nf` (e.g. `EPHYS_PREPROCESSING`,
  `KILOSORT4_SPIKESORT`, `NWB_UNITS`). Run it with `nextflow run main.nf` or
  `nextflow run AllenNeuralDynamics/aind-ephys-pipeline-refactor -r <version>`.
- The code of each step is a script in `bin/` (`bin/<step>.py`), part of this pipeline; its header carries the
  licence. Each module declares its inputs, which
  Nextflow stages into the task directory under their own names, and passes them to the script as arguments
  (`--session`, `--job`, `--preprocessed`, ...); outputs are written there and declared as named emits. Per-job steps
  carry a `meta` map (`id`: the recording; `row`, `segment`, `shank`, `row_jobs`, and `status`, set from the
  preprocessing and sorting outputs and used instead of probing for `error.txt`) and are joined by it, so each task
  receives only its own recording's files; each step emits one item per job and the workflow extends one lane per
  job with it.
  Tasks no longer clone the step repositories at run time.
- A single `nextflow.config` holds every parameter with its default (pipeline options and step parameters) and the
  profiles; `nextflow_schema.json` describes every parameter, and nf-schema's `validateParameters()` checks them when
  the pipeline starts (an unknown parameter stops the run).
- Parameters are passed to the steps as command-line flags: each module passes its step section's values to its
  script, one flag per value
  (`params.kilosort4_batch_size` -> `spikesort_kilosort4.py --sorter.batch_size 60000`), and
  the script rebuilds the parameter dictionary it uses from them. This replaces the parameter file
  (`full_params.json`, built by `subworkflows/local/utils_aind_ephys`) that every step read with `--params`.
- The input is a sample sheet, `--input samplesheet.csv` (validated with nf-schema against
  `assets/schema_input.json`): one row per stream, `id,format,path,stream,start,end`, for four formats. AIND Zarr
  streams (`s3://…/ecephys_compressed/*.zarr`) are read in place on S3; SpikeGLX, Open Ephys and NWB rows are
  converted once (new `EPHYS_CONVERT` step, `bin/convert_to_zarr.py`) to a compressed Zarr in the work directory that
  every following step reads in place. Each row is sliced to its interval. One format and one session per run, each
  stream once; only the session's metadata JSON files are staged.
- Job planning: `EPHYS_PLAN` (`bin/plan_jobs.py`) opens each row (metadata and timestamps only) and splits it into one
  job per recording segment and shank (`bin/recording_jobs.py`), writing a `job_<recording>.json` description of each;
  preprocessing and every following step run per job in parallel, so the shanks of a multi-shank probe are
  preprocessed (and retried) separately instead of one after another in a single task. `job_dispatch.split_segments` / `split_groups` / `skip_timestamps_check` are now
  `preprocessing_split_segments` / `preprocessing_split_groups` / `preprocessing_skip_timestamps_check`. Results go to the pipeline's
  `outputDir` (`RESULTS_PATH`, or `-output-dir <dir>`; one is required), published with Nextflow workflow outputs
  (`publish:` / `output {}` in `main.nf`) instead of per-process `publishDir`.
- `-params-file` is merged over the defaults: a parameter file only needs the values to change. The postprocessing
  extensions to compute are listed in `postprocessing_extensions` (default: all; `random_spikes` is required),
  replacing "set an extension to `null`".
- Every parameter is a single value, so launchers that pass parameters on the command line can set all of them:
  lists are comma-separated text (`postprocessing_extensions`, `postprocessing_qm_metric_names`,
  `postprocessing_qm_silhouette_method`, `preprocessing_bad_channels_channel_filters`,
  `kilosort25_projection_threshold`), and "number or null" parameters have a single type (a launcher sent `0.1` as
  text, which nf-schema converts only for single-type parameters).
- Step parameters are flat, prefixed parameters (`preprocessing_*`, `kilosort4_*`, `kilosort25_*`,
  `spykingcircus2_*`, `lupin_*`, `dartsort_*`, `postprocessing_*`, `curation_*`, `nwb_ecephys_*`, `nwb_units_*`)
  instead of nested sections, set like any Nextflow
  parameter (`--kilosort4_batch_size 30000`, `--preprocessing_filter_type bandpass`) or in `-params-file`.
  `nextflow_schema.json` groups them by step, with one group per sorter ("Kilosort4 (used when sorter =
  kilosort4)"), so a launcher shows them by step and sorter instead of as one `step_parameters` object. Only the
  chosen sorter's parameters are used.
- Only settings that differ from the library defaults, are commonly tuned or that the pipeline needs are parameters
  (86 instead of 363); every other setting uses the default of SpikeInterface, Kilosort or DARTsort (the versions
  pinned in the images), so the computed results are unchanged. SpykingCircus2's nested settings are merged into the
  sorter's defaults by its script, since `run_sorter` replaces a whole nested section it is given.
- The pipeline version is `manifest.version` in `nextflow.config`, and the container images are tagged with it. The
  image of every process is set in one place, the `CONTAINERS`
  section of `nextflow.config`, instead of in each module.
- Exactly one compute label per process in `conf/base.config`, which sets its CPUs, memory, time and GPU:
  `process_single` (1 CPU, 8 GB), `process_single_memory` (1, 16 GB), `process_low` (4, 32 GB), `process_medium`
  (8, 64 GB), `process_high` (16, 64 GB), `process_gpu` (8, 30 GB, 1 GPU), each step on the smallest label that holds
  its peak memory in a full-session run (curation and visualization on `process_single`, NWB units on
  `process_single_memory`, NWB ecephys on `process_low`, quality control on `process_medium` for its saturation
  check, NWB LFP on `process_high`). Each step that runs parallel jobs is given its task's CPUs as an argument (`--n-jobs ${task.cpus}`)
  instead of the `N_JOBS_EXT` environment variable; the results collector gets the pipeline URL and version as
  `--pipeline-url` / `--pipeline-version` instead of `PIPELINE_URL` / `PIPELINE_VERSION`. The modules no longer
  export `CODE_REPO` / `CODE_VERSION`; the steps record this pipeline's repository (`--pipeline-url`) as the code of
  their processing metadata, with no code version.
- GPU isolation: only the GPU sorters (Kilosort2.5, Kilosort4, DARTsort) get a GPU, and they stop with an error if
  none is visible (`nvidia-smi` check) instead of falling back to the CPU.
- Tasks killed for lack of memory or time (exit codes 130-145, 104, 175) are retried twice with more memory and
  time.
- Profiles: `docker`, `apptainer` and `singularity` (local executor). Site settings are added with
  `-c site.config` on top of the pipeline configuration.
- Each container image is built from a `Dockerfile` and an `environment.yml` with exact package locks in
  `modules/local/<tool>/` (`ephys`, `kilosort25`, `kilosort4`, `dartsort`, `nwb`); base images are pinned by digest.
  `fsspec` is added to the base image (needed by `s3fs` to read the Zarr streams from S3).
- `provenance.json` records the pipeline version, the sorter, the command line and the parameters of the run.
- `export_default_params.py` moved from `scripts/` to `tests/`.
- The documentation is now `README.md`, `docs/usage.md`, `docs/output.md` and this changelog.

- Quality control runs per job from the job's own outputs (preprocessed recording, motion, analyzer with the
  curation labels applied in memory, curation, visualization links, preprocessing data process) instead of the
  results collector's outputs: it no longer waits for every job and the results collector, and each QC task stages
  only its own recording.
- Every per-job `join` fails on a missing or duplicated job (`failOnMismatch`, `failOnDuplicate`) instead of
  silently dropping it.
- With Docker (incl. AWS Batch) every task gets a 16 GB `/dev/shm` and `--memory-swappiness 20`; the GPU check runs
  only where `nvidia-smi` is installed (it runs inside the container on AWS Batch).

- Data movement and the wrap-up use Nextflow's own features instead of the Code Ocean "results asset":
  - each job's analyzer is passed to curation, visualization, QC and NWB units by its location and read in place (only
    the arrays a step uses), instead of being copied into every task; visualization and QC receive the preprocessed
    recording's description only, not the preprocessed traces;
  - every job's results are published by the workflow outputs as soon as its task finishes, renamed into the results
    layout (`preprocessed/`, `spikesorted/`, `postprocessed/`, `curated/`), instead of being copied through one final
    task;
  - converted SpikeGLX / Open Ephys / NWB streams are written once to `<outputDir>/raw` (`storeDir`), where the
    analyzers keep referring to them; a re-run skips the conversion;
  - the results collector is replaced by `EPHYS_METADATA` (`bin/aind_metadata.py`), which writes `processing.json`,
    `data_description.json`, `visualization_output.json` and the session metadata files from small JSON files only;
    every step's data-process record reaches it through a `data_process` topic channel;
  - curation saves the curated sorting (`curated/<recording>`, unit labels as properties, `curation.json`); the
    published analyzer is no longer modified to carry the labels;
  - the LFP is computed per sample sheet row in parallel (`NWB_LFP`, `bin/nwb_lfp.py`), and `NWB_ECEPHYS` writes it;
    `NWB_UNITS` reads each job's analyzer in place and its unit labels, no longer the collected results.
- Every staged file name is quoted on the command line (AIND recording names contain spaces).
- Exit codes drive Nextflow's retries (as in spirpinias/zarrlazyread): every step exits through
  `bin/exit_codes.py`, which turns its failure into 137 (out of memory), 75 (transient S3 / network error), 65 (bad
  input) or 1 (anything else); the S3 openings of recordings, analyzers and Zarr streams are retried in place with
  backoff; handlers that carry on after a failure (skip a recording, write mock results) let out-of-memory and S3
  errors through. `conf/base.config` retries 130-145 (not 135), 75, 104, 175-177 and a killed container (no exit
  code) up to 3 times with more memory and time, stops at once when the container image cannot be pulled, and
  otherwise lets running tasks finish and stops.
- `outputDir = "${System.getenv('RESULTS_PATH')}"`: results go to `RESULTS_PATH`, or to `-output-dir <dir>` when
  given; with neither, the pipeline stops before running a task. `--outdir` is not used; `validation.ignoreParams`
  keeps a launcher that still passes it from being stopped by the unknown-parameter check.
- `nextflow_schema.json` declares only parameter groups under `$defs`: launchers that read the schema treat every
  `$defs` entry as a parameter group and passed the properties of the former shared sub-schemas (`--chunk_duration`,
  `--progress_bar`, `--skip_motion_correction`, ...) as unknown top-level parameters, which stopped the run.
- A sorting failure always fails its task, with the exit code that tells Nextflow whether to retry it.
- Target Nextflow version: 25.10.4 (`manifest.nextflowVersion = '>=25.10.4'`); verified under its default (v1) and
  strict (v2) parsers.
- Postprocessing sizes numba's threads (correlograms, template similarity) by the task's CPUs (`NUMBA_NUM_THREADS`)
  instead of every core of the host, and logs how long each phase and each extension of a recording took (`TIME ...`
  lines in the task log; SpikeInterface records an extension's runtime, and the extensions computed in one shared pass
  over the recording carry that pass's runtime). The computed results are unchanged.
- Every process caps the OpenMP, MKL, OpenBLAS and numba thread pools to its CPUs (`OMP_NUM_THREADS`,
  `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMBA_NUM_THREADS` = `task.cpus`, as in aind-ephys-pipeline#175 and
  #178): by default each pool starts one thread per core of the host, not of the task, and tasks sharing an AWS
  Batch instance oversubscribe its cores. PyTorch's CPU threads (Kilosort4, DARTsort) follow `OMP_NUM_THREADS`.

### Removed

- The results collector (`EPHYS_RESULTSCOLLECTOR`, `bin/results_collector.py`): its file copying, path rewriting and
  `ecephys_session` replacement, and `results_collector.pipeline_data_path`. QC's unused
  `qc_<recording>_data_description.json` output.
- The parameter plumbing: `buildFullParams` and its helpers (`subworkflows/local/utils_aind_ephys`), the
  `full_params.json` parameter file and the `--params` argument of every step; `--extra_params` and the legacy
  `--<step>_args` / `--visualization_kwargs` strings; `--runmode` (set its few parameters instead, see
  docs/usage.md); `spikesorting.sorter` (use `--sorter`); the `logging` section and the log-schema option (every
  step logs to stdout).
- Parameters equal to the library defaults (225): 35 Kilosort4, 20 Kilosort2.5, 30 SpykingCircus2, 25 Lupin, 56 DARTsort,
  15 preprocessing, 42 postprocessing (28 quality-metric settings, 12 extension settings, 2 noise-level slicing values)
  and 2 SLAy values. The Bombcell thresholds (37) and the visualization settings (17) are now constants in
  `bin/curation.py` and `bin/visualization.py`, with today's values; the Visualization parameter group is gone.
- `progress_bar`, every `job_kwargs` (the steps use `chunk_duration` 1 s, no progress bar, and `--n-jobs`), the
  sorters' `raise_if_fails` (handled by the exit codes) and the Kilosort4 wrapper `clear_cache` (the sorter's own
  `kilosort4_clear_cache` remains).
- Parameters that could not be passed as single values or had no effect: `preprocessing.custom_preprocessing_pipeline`
  and the empty keyword maps (`motion_correction.*_kwargs`, SpykingCircus2 `method_kwargs` / `pipeline_kwargs` /
  `job_kwargs`, Lupin `preprocessing_dict` / `job_kwargs`; the scripts use `{}` as before), the postprocessing
  extensions without parameters (`templates`, `spike_amplitudes`, `amplitude_scalings`, `valid_unit_periods`; always
  computed), `nwb_ecephys.lfp.*` (never read), `quality_control.pipeline_data_path` (never read),
  `results_collector.pipeline_results_path` (the module passes `outputDir`), and the DARTsort sorter values the
  script always overwrote (`matching_threshold`, `initial_threshold`, `subsampling_presence`, `postprocessing`,
  `n_jobs_small`).
- `--ecephys_path` (replaced by `--input`), the job dispatch step (`EPHYS_JOBDISPATCH`, `bin/job_dispatch.py`,
  `bin/job_dispatch_get_max_recording_duration_min.py` and the max-duration log line), the session scan, the
  `spikeinterface` input format with `job_dispatch.spikeinterface_info`,
  `job_dispatch.multi_session`, `job_dispatch.debug` / `debug_duration` (use a row's `start` / `end`), and the
  local tests for the removed formats (`tests/test_pipeline_local_si.sh`, `tests/test_pipeline_local_nwb.sh`).
  Quality control's behaviour-event metrics are skipped (they need the session's `behavior/` folder, which is not
  staged).
- Pipeline options: `--ecephys_url` and the `DATA_PATH` environment variable (the input is `--ecephys_path`),
  `--container_tag` and the `CONTAINER_TAG` environment variable (images are tagged with the pipeline version),
  `--n_jobs` (each step uses its task's CPUs), `--pipeline_version` (also gone from `full_params.json` and the
  test parameter files), `--pass_pipeline_paths` (`results_collector.pipeline_results_path` is always filled in
  with `outputDir`; `pipeline_data_path` is only set from the step parameters), and the compute options
  `--max_cpus`, `--max_memory`, `--max_time` (no `resourceLimits`) and `--gpu_id`.
- The `extra_installs` parameter: nothing is installed while the pipeline runs; every package is in the images'
  `environment.yml` locks. `mtscomp` (reader of compressed SpikeGLX `.cbin` data) is added to the base and NWB
  images, which read the raw data.
- In the step scripts: the `--data-dir` / `--results-dir` / `--scratch-dir` folders, and branches the pipeline never
  reaches (test-mode `*_pipeline_output_test` folders, standalone "single sorted asset" inputs, `phy_*`,
  `timestamps/`, legacy non-zarr analyzers, NWB_ECEPHYS input NWB files). The unused `max_duration_minutes` input of
  every process.
- The Code Ocean capsule layout: `bin/aind_capsule.sh`, the capsule folders (`capsule/data`, `capsule/results`) and
  the `run` scripts of the step repositories; in the step code, the `CO_CPUS` fallback for `N_JOBS_EXT` and the AWS
  Batch branch of the results collector.
- Sphinx documentation (`docs/source/`, Read the Docs configuration).
- The parameter editor web app (`params_app/`).
- Code Ocean support: the `codeocean` profile, the `.codeocean/` folder and the forwarding of AWS credentials to
  tasks.
- SLURM and AWS Batch support: `slurm_submit.sh`, `nextflow_slurm.config`, the SLURM-only "allocated task time"
  message of every step and the `tests/test_pipeline_slurm.sh` test.
- The Nextflow run reports written by default (`dag`, `report`, `timeline`, `trace` in `nextflow.config`);
  request them with `-with-report`, `-with-timeline`, `-with-trace`, `-with-dag`.
- The GitHub Actions workflows and scripts (`.github/`): image builds, Nextflow tests, version, changelog and
  parameter checks, release. The test parameter files moved to `tests/params/`.
- `pipeline_version.txt`, `process_versions.env`, `default_params.json`, `default_params_schema.json` (replaced by
  `nextflow_schema.json`) and `params_co.json`.
- `nextflow_local.config` (replaced by the profiles in `nextflow.config`).
- The `--params_file` option (use Nextflow's `-params-file`) and the `--<step>_repo` / `--<step>_version`
  overrides.

### Fixed

- DARTsort's `tmpdir_parent` default is the task's own `scratch` folder (it was `../scratch`, from the Code Ocean
  capsule layout).
- DARTsort was missing from `provenance.json` and from the step parameter overrides.
- A recording skipped in preprocessing (too short, too many bad channels) no longer stops the run. Its placeholder
  analyzer was taken for a transient S3 error ("Cannot open ...: nothing found at path") and retried until the run
  failed in curation; visualization was called without a preprocessed recording, QC opened the placeholder, and
  `NWB_UNITS` received it. The skipped recording now goes through every step as intended (curation's mock results,
  QC's raw evaluations only, no units in the NWB file).

## [1.5.0] - 2026-10-30

Major release with new features and updated dependencies.
You should update your parameter files to be compatible with the new schema.

### Pipeline

- Add new `save_provenance` step to the pipeline, which waves a `provenance.json` file containing
  the provenance information (versions, parameters, etc).
- Fix support for inconsistent streams in NWB processes ([aind-ecephys-nwb#27](https://github.com/AllenNeuralDynamics/aind-ecephys-nwb/pull/27) - [aind-units-nwb#35](https://github.com/AllenNeuralDynamics/aind-units-nwb/pull/35)).
- Validate the parameters file with the [nf-schema](https://nextflow-io.github.io/nf-schema/) plugin when the pipeline starts,
  instead of with a `validate_params` process. Invalid parameters now stop the pipeline before any process (or container) runs.
  **Requires Nextflow >= 25.10** (`nf-schema@2.7.3`).
- Add `PYTHONNOUSERSITE = 1` to slurm config to prevent apptainer/singularity to use local Python site packages.
- Add dotted parameters via command line (e.g. `--preprocessing.filter_type=bandpass`)
- Add support for the new `dartsort` spike sorter.

### Refactor

- Unified `main_multi_backend` with `main`, so all executors (including CodeOcean) use the same pipeline.
- Parameters schema (`default_params_schema.json`) moved from JSON Schema draft-07 to draft 2020-12, as required by `nf-schema`.
  The parameters editor (`params_app`) now uses the AJV 2020-12 validator.
- Moved `pipeline/bin/validate_params.py` to `validate_params.yml` (an inline nf-schema script): it is only used by CI.
- Refactored parameter propagation: each process now takes the full params as `capsule/params.json`.
- The `main.nf` is now in charge of looking for a `data_description.json` file in the input directory and set the `acquisition_name` field for `logging`.

### Build

- Forward AWS credentials to tasks in Code Ocean using the new `awsCredentialsExports` function.
- Update `figpack` to version 0.3.21

### Deprecations

- Default schema updated to 1.5.* and incompatible with previous versions

### Package versions

- `spikeinterface` version: 0.105.4
- `aind-data-schema` version: 2.9.1
- `neo` version: 0.14.6
- `pynwb` version: 4.2.0
- `kilosort4` version: 4.1.7

## [1.4.1] - 2026-10-14

Minor release with a new CI/CD and release workflow and minor updates:

### Pipeline

- Update default params and schema for QC parameters, with CI validation
- Update visualization step to use [Figpack](https://figpack.org/) instead of `SortingView`

### CI/CD

- Enforce a `feature/fix -> dev -> main` workflow with automatic releases on merge to `main`
- PRs to `dev`: check the pipeline version is ahead of the latest release and that release notes are updated
  (skip with the `skip-changelog` label)
- PRs to `dev`: build and push `{version}-dev` containers (only if missing or outdated) before running the Nextflow tests
- PRs from `dev` to `main`: check release notes are finalized and promote `{version}-dev` containers to `{version}`
- Merge to `main`: create git tag and GitHub release and tag containers as `latest`
- Containers are cached once per run and shared across all Nextflow test jobs
- Merged all Nextflow test workflows into a single reusable matrix workflow

### Containers

- Use `archive.debian.org` apt sources in base and NWB images (Debian 11 bullseye is EOL)
- Install CPU-only `torch` in the base image (11.3GB -> 3.7GB)

### Refactor

- `scripts/pull_pipeline_images.sh`: add `--engine docker` option, resolve the default tag from `pipeline_version.txt`,
  fix sorter images (`spykingcircus2` and `lupin` use the base image) and add `--sorter none`
- Rename `capsule_versions.env` to `process_versions.env`
- Rename `{STEP}_COMMIT` to `{STEP}_VERSION` in `process_versions.env`
- Remove `CONTAINER_TAG` from `process_versions.env`: default is now `pipeline_version.txt`
- Move `EXTRA_INSTALLS` from `process_versions.env` to the `extra_installs` parameter (Nextflow config or
  `--extra_installs`, comma-separated), so `process_versions.env` only contains process versions

### Deprecations

- Default schema updated to 1.4.1+ and incompatible with previous versions (metrics section)

### Package versions

- `spikeinterface` version: 0.105.2
- `aind-data-schema` version: 2.9.1
- `neo` version: 0.14.5
- `pynwb` version: 4.2.0
- `kilosort4` version: 4.1.7

## [1.4.0] - 2026-10-02

Major release with new features and updated dependencies.
You should update your parameter files to be compatible with the new schema.

### Features

- Updated SpikeInterface to version 0.105.0
- Added parameter validation as a pipeline process

### Tests

- Extended tests to check results against expected outputs for all streams

### Deprecations

- Default schema updated to 1.4.* and incompatible with previous versions

### Refactor

- Added dev/main targets for building/pushing containers
- Rename `requirements.txt` to `package-versions.txt`
- Added parameter validation as a process
- Add `pipeline/pipeline_version.txt`
- Add explicit `CONTAINER_TAG` in `process_versions.env`
- Moved `sample_data` under `tests`
- Move `pull_pipeline_images.sh` under `scripts`
- Add optional `logging` section to params to control logging across processes
- Add option to override process repo/commit via CLI (important to customize runs, e.g. swapping to a remove artifact preprocessing without needing to write other files)
- Add option to override `CONTAINER_TAG` via config or CLI

### Package versions

- `spikeinterface` version: 0.105.0
- `aind-data-schema` version: 2.8.1
- `neo` version: 0.14.5
- `pynwb` version: 4.0.0
- `kilosort4` version: 4.1.7

## [1.3.3] - 2026-09-11

Minor release with bug fixes.

### Bug fixes

- preprocessing: fix bad channel logic - which was inverted previously ([preprocessing PR](https://github.com/AllenNeuralDynamics/aind-ephys-preprocessing/pull/38))
- visualization: fix a SortingView bug in template rendering ([SpikeInterface PR](https://github.com/SpikeInterface/spikeinterface/pull/4774) in v0.104.9)

### Nextflow

- Fix: separate versions and params to enable caching (#127)

### Package versions

- `spikeinterface` version: 0.104.9
- `aind-data-schema` version: 2.8.1
- `neo` version: 0.14.5
- `pynwb` version: 4.0.0
- `kilosort4` version: 4.1.7

## [1.3.2] - 2026-07-31

Minor release with bug fixes.

### Bug fixes

- Remove `peak_sign` from `amplitude_cutoff` and `amplitude_median` metrics, since they have been removed and resulted in NaN values
- Fix NWB metadata propagation when starting from an NWB file (issues #116 - #121)
- Fix dumping of preprocessed JSON when motion estimation is skipped
- Better handling of timestamps in QC step

### Tests

- Extended tests to multi-shank and named NWB devices, including checks for correct metadata propagation

### Package versions

- `spikeinterface` version: 0.104.8
- `aind-data-schema` version: 2.8.1
- `neo` version: 0.14.5
- `pynwb` version: 4.0.0
- `kilosort4` version: 4.1.7

## [1.3.1] - 2026-07-17

Minor release with bug fixes and updated dependencies.

### Bug fixes

- Fix visualization and QC steps to handle multi-segment recordings correctly when `split_segments` is set to `False` in the job dispatch parameters.

### Tests

- Extended tests multi-segment recordings with/without `split_segments`

### Package versions

- `spikeinterface` version: 0.104.8
- `aind-data-schema` version: 2.8.1
- `neo` version: 0.14.5
- `pynwb` version: 4.0.0
- `kilosort4` version: 4.1.7

## [1.3.0] - 2026-07-03

Major release with new features and updated dependencies.

### Features

- Added `Lupin` spike sorter to the pipeline

### Tests

- Extended tests to check results against expected outputs for all streams

### Processing steps

- curation: add Bombcell labels and SLAy auto-merge suggestions
- curation: package curation.json for each stream
- quality_control: new curation metric with summary curation results

### Package versions

- `spikeinterface` version: 0.104.8
- `aind-data-schema` version: 2.8.1
- `neo` version: 0.14.5
- `pynwb` version: 4.0.0
- `kilosort4` version: 4.1.7

## [1.2.4] - 2026-06-18

Minor bugfix release with:

### Testing

- Add unsigned stream for testing
- Add workflow to test pipeline from spikeinterface Zarr format

### Parameters

- Add missing `preprocessing/min_preprocessing_duration` parameter to default parameters

### Processing steps

- job dispatch: skip NWB ElectricalSeries with no channel locations
- preprocessing: clean up skip logic
- spikesort spykingcircus2: remove `is_merged` property before saving sorting output
- NWB ecephys: handle unsigned dtype
- NWB units: fix probe_model_name logic when missing probe_device_name
- quality control: handle unsigned dtype

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.2.3] - 2026-06-10

Minor bugfix release with:

### Testing

- add short stream to test skipping of short recordings

### Processing steps

- preprocessing: fix bug due to variable naming when streams are too short

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.2.2] - 2026-05-28

Minor bugfix release with:

### General

- add pipeline version to JSON schema

### Processing steps

- job dispatch: raise if no recordings are found
- job dispatch: handle empty debug duration if debug is false
- preprocessing: automatically convert unsigned recordings to signed

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.2.1] - 2026-05-21

Minor bugfix release and sync with the latest versions of processing steps.

- quality control: fix bug in saturation detection
- nwb-ecephys: fix creation of NWB Device for Neuropixels Quad-Base probes
- nwb_units: fix postprocessed stream names and remove saving of additional devices

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.2.0] - 2026-05-08

The main changes in this release are:

- Increased pipeline flexibility ([#98](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline/pull/98)):
  - job_dispatch: enhanced `spikeinterface` input option to accept spikeinterface-native datasets (e.g. binary folder / zarr / JSON / PKL)
  - preprocessing: option to provide a custom preprocessing pipeline and use `apply_preprocessing_pipeline`
  - postprocessing: flexibility in defining extensions, with minimal requirements of `random_spikes` and `templates`
  - curation / visualization / QC / NWB units: more robust against missing extensions and metrics
- Rebuilt container images, now running on non-root users and defining CACHE folders internally to avoid permission issues ([#103](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline/pull/103) / [#104](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline/pull/104))

> [!WARNING]
> The updates to the `preprocessing` and `postprocessing` steps modified the expected structure of parameters file.
> Please take a look at the updated parameters file documentation and update your parameters file accordingly when using this new release.
> You can use the parameter editor webapp (`python params_app/serve.py`) to easily create and validate your parameters file.

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.1.1] - 2026-04-24

Minor release of the AIND Ephys Pipeline with a bug fix on the NWB units.

### Fixes

- NWB units always copies input NWB file to results ([nwb units #20](https://github.com/AllenNeuralDynamics/aind-units-nwb/pull/20))

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.1.0] - 2026-04-09

Minor release of the AIND Ephys Pipeline, which includes bug fixes.

The main changes in this release are:

- Explicit specification of `N_JOBS_EXT` env variable for SLURM systems
- Add `EXTRA_INSTALLS` variable in the `process_versions.env` file to specify extra packages needed for the reader.
- Add mechanism to merge CLI args with JSON params

### Fixes

- Explicit specification of `N_JOBS_EXT` env variable for SLURM systems
- Fix NWB export group naming
- Fix NEO issue when importing CBIN files

### Package versions

- `spikeinterface` version: 0.103.2
- `aind-data-schema` version: 2.4.0
- `neo` version 0.14.4

## [1.0.0] - 2025-08-29

Major release of the AIND Ephys Pipeline, which includes several new features and bug fixes.

The main changes in this release are:

- Update to DSL2 over DSL1 for nextflow scripts
- Unification of pipeline script for multiple backends (`main_multi_backend.nf`)
- Possibility to use a single JSON file for parameters
- Addition of `spikeinterface` input type (which supports any SpikeInterface-supported format)

### Fixes

- Additional fixes for NWB export with multi-shanks and multi-groups
- Fix remapping of preprocessed and postprocessd data in result collector
- Fix output results: from symlinks to copy

### Features

- Motion estimation: support for failed estimation and parameter tuning on probe span

### Package versions

- `spikeinterface` version: 0.103.0
- `aind-data-schema` version: 1.3.0
