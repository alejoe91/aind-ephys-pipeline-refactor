# AllenNeuralDynamics/aind-ephys-pipeline-refactor: Output

## Introduction

This document describes the output produced by the pipeline. The steps run in the Nextflow work directory, and the
workflow outputs (the `output {}` block of `main.nf`) publish their results to the results directory: the
pipeline's `outputDir`: `RESULTS_PATH`, or `-output-dir` when given (`nextflow.config`). Each job's results are
published as soon as its task finishes, renamed into the layout below; the session-level files (AIND metadata, the
quality control report, NWB files, provenance) when their step finishes. With one sample sheet row the layout is at
the top of the results directory; with several, each session has its own copy of it under `<outputDir>/<id>/`.

## Pipeline overview

The pipeline is built using [Nextflow](https://www.nextflow.io/) and processes data with the following steps. The
steps marked *per job* run once for each job: job dispatch splits each stream of the session into one job per shank
(channel group) and, with `job_dispatch_split_segments`, recording segment.

- [Job dispatch](#job-dispatch) (`EPHYS_JOB_DISPATCH`, once per session, i.e. sample sheet row)
- [Preprocessing](#preprocessing) (`EPHYS_PREPROCESSING`, per job)
- [Spike sorting](#spike-sorting) (`KILOSORT25_SPIKESORT`, `KILOSORT4_SPIKESORT`, `SPYKINGCIRCUS2_SPIKESORT`,
  `LUPIN_SPIKESORT` or `DARTSORT_SPIKESORT`, per job)
- [Postprocessing](#postprocessing) (`EPHYS_POSTPROCESSING`, per job)
- [Curation](#curation) (`EPHYS_CURATION`, per job)
- [Visualization](#visualization) (`EPHYS_VISUALIZATION`, per job)
- [AIND metadata](#aind-metadata) (`EPHYS_METADATA`)
- [Quality control](#quality-control) (`EPHYS_QUALITYCONTROL` per job, `EPHYS_QCCOLLECTOR`)
- [NWB export](#nwb-export) (`NWB_ECEPHYS`, `NWB_UNITS`)
- [Provenance](#provenance) (`EPHYS_PROVENANCE`)
- [Nextflow reports](#nextflow-reports)

### Job dispatch

`EPHYS_JOB_DISPATCH` (a port of [aind-ephys-job-dispatch](https://github.com/AllenNeuralDynamics/aind-ephys-job-dispatch))
finds the session's AP streams and their LFP streams (see [usage.md](usage.md#input)), leaving out the
`skip_streams` matches, applies the `job_dispatch_timestamps_strategy` and `job_dispatch_min_recording_duration`,
slices the streams to the sample sheet interval and splits them into jobs (per recording segment and shank, e.g. for
NP2.0 four-shank probes). It writes a `job_<recording>.json` description of each job that the following steps read
(not published). `<recording>` names every per-job output below, e.g.
`experiment1_Record Node 101#Neuropix-PXI-100.ProbeA-AP_recording1_group0` (AIND, Open Ephys) or
`block0_imec0.ap_recording1` (SpikeGLX).

### Preprocessing

[aind-ephys-preprocessing](https://github.com/AllenNeuralDynamics/aind-ephys-preprocessing) (`EPHYS_PREPROCESSING`,
one task per job) then prepares each job's recording:

- phase shift correction
- highpass (default) or bandpass filtering
- denoising: bad channel removal, then common median reference (`cmr`) or highpass spatial filter (`destripe`)
- artifact removal (`preprocessing.default_preprocessing_pipeline.detect_and_remove_artifacts`, by default saturation detection)
- motion estimation, and optionally correction

Recordings shorter than `preprocessing.min_preprocessing_duration` or with too many bad channels are skipped.

Published per job to `preprocessed/<recording>.json` (and the motion to `preprocessed/motion/<recording>`).

### Spike sorting

The selected sorter (`spikesorting.sorter`, default `kilosort4`) runs on each preprocessed job:

- [Kilosort2.5](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-kilosort25) (`KILOSORT25_SPIKESORT`, GPU)
- [Kilosort4](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-kilosort4) (`KILOSORT4_SPIKESORT`, GPU)
- [SpykingCircus2](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-spykingcircus2) (`SPYKINGCIRCUS2_SPIKESORT`)
- [Lupin](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-lupin) (`LUPIN_SPIKESORT`)
- [DARTsort](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-dartsort) (`DARTSORT_SPIKESORT`, GPU)

Published per job to `spikesorted/<recording>` (successful sorts).

### Postprocessing

[aind-ephys-postprocessing](https://github.com/AllenNeuralDynamics/aind-ephys-postprocessing) combines the
preprocessed recording and the sorting into a SpikeInterface `SortingAnalyzer`:

- removal of duplicate units (`postprocessing.duplicate_threshold`)
- computation of the *extensions* in `postprocessing.extensions`: random spikes, noise levels, waveforms, templates,
  spike amplitudes, template similarity, correlograms, ISI histograms, unit locations, spike locations, template
  metrics, principal components, amplitude scalings, valid unit periods and quality metrics

Only `random_spikes` and `templates` are required; the others can be switched off (see
[usage.md](usage.md#setting-step-parameters)).

Published per job to `postprocessed/<recording>.zarr` once curation has written its unit labels into it (sorted
jobs only; the placeholder analyzers of skipped jobs are not published). The following steps read the analyzer in
place (only the arrays they use), without copying it into their tasks.

### Curation

[aind-ephys-curation](https://github.com/AllenNeuralDynamics/aind-ephys-curation) labels the units:

- quality-metric thresholds (`curation.qc_thresholds`, by default on refractory period contamination, presence
  ratio and amplitude cutoff), stored as the `default_qc` property (`True`/`False`)
- noise, MUA or SUA classification with the
  [UnitRefine](https://www.biorxiv.org/content/10.1101/2025.03.30.645770v1.full) pretrained classifiers, stored as
  the `decoder_label` property
- good, MUA or noise classification with [Bombcell](https://zenodo.org/records/8172822)
- automatic merge suggestions with [SLAy](https://www.biorxiv.org/content/10.1101/2025.06.20.660590v2)

Curation writes the unit labels into the analyzer in place, as sorting properties (`default_qc`, `unitrefine_*`,
`bombcell_label` and the `decoder_label` / `decoder_probability` aliases), so `postprocessed/<recording>.zarr` carries
them. It also saves the curated sorting, with the same labels as unit properties, and `curation.json`; published
per job to `curated/<recording>`.

### Visualization

[aind-ephys-visualization](https://github.com/AllenNeuralDynamics/aind-ephys-visualization) creates, for each job:

- *timeseries*: snippets of raw and preprocessed data, drift map and motion plots, also saved as static images
- *sorting_summary*: an interactive view to inspect and curate the spike sorting results

The interactive views are uploaded to [Figpack](https://figpack.org/) when it is configured (see
[usage.md](usage.md#figpack)).

The links are gathered in `visualization_output.json` by the AIND metadata step.

### AIND metadata

`EPHYS_METADATA` (from [aind-ephys-results-collector](https://github.com/AllenNeuralDynamics/aind-ephys-results-collector))
writes the session-level AIND metadata from small JSON files only: `processing.json` (every step's data process,
with the pipeline URL and version as its code, merged with the session's own processing record), the derived
`data_description.json`, `visualization_output.json` and a copy of the session's other metadata files. Published at the root of the results directory.

### Quality control

[aind-ephys-processing-qc](https://github.com/AllenNeuralDynamics/aind-ephys-processing-qc) runs quality control
checks on each job's results (`EPHYS_QUALITYCONTROL`, one task per job, from that job's own outputs: it starts as
soon as the job's visualization is done, without waiting for the other jobs), and
[aind-ephys-qc-collector](https://github.com/AllenNeuralDynamics/aind-ephys-qc-collector) merges them into a
single quality control report with its figures (`EPHYS_QCCOLLECTOR`). The collector's outputs are published at the
root of the results directory. With `quality_control_compute_event_metrics` (default on), QC also computes the event
metrics: saturation, and the HARP behavior events when the session's `behavior/` folder is staged (not for an AIND
session read in place on S3, of which only the metadata files are staged). Recordings shorter than
`quality_control_min_duration_allow_failed` (300 s) are allowed to fail their tagged metrics.

### NWB export

- `NWB_LFP` ([aind-ecephys-nwb](https://github.com/AllenNeuralDynamics/aind-ecephys-nwb)) computes the LFP of each
  stream, one task per stream, as soon as job dispatch is done, in parallel with the per-job steps (when `nwb_ecephys.write_lfp` is on, the
  default).
- `NWB_ECEPHYS` writes session and subject information, the ecephys metadata, the LFP and, optionally, raw data
  (`nwb_ecephys.write_raw`, default off).
- [aind-units-nwb](https://github.com/AllenNeuralDynamics/aind-units-nwb) (`NWB_UNITS`) adds the sorted and curated
  units to these files, from each job's analyzer (read in place) and unit labels.

There is one NWB file per block/segment, containing all the streams (probes) of that block/segment. The backend is
Zarr by default (`nwb_ecephys.backend`: `zarr` or `hdf5`). Published to `nwb/`.

### Provenance

`EPHYS_PROVENANCE` writes `provenance.json` at the root of the results directory, with:

- the pipeline URL and version (`pipeline_url`, `pipeline_version`), the commit and revision that ran
  (`pipeline_commit`, `pipeline_revision`, set when Nextflow runs the pipeline from its repository, e.g. with `-r`), the tag of the
  container images (`container_tag`, the pipeline version), the sorter and the command line
- the parameters of the run (`parameters`): the defaults from `nextflow.config` with `-params-file` and
  command line values applied, as the modules passed them to the steps

### Nextflow reports

The pipeline does not write Nextflow run reports by default. Ask for them on the command line, e.g.:

```bash
nextflow run pipeline/main.nf -profile docker --input samplesheet.csv \
    -with-report results/nextflow/report.html -with-timeline results/nextflow/timeline.html \
    -with-trace results/nextflow/trace.txt -with-dag results/nextflow/dag.html
```

- `report.html`: resource usage and task details
- `timeline.html`: timeline of all tasks
- `trace.txt`: one line per task (status, resources, duration)
- `dag.html`: the workflow graph

## Directory structure

```
<outputDir>/
├── preprocessed/                 # preprocessing
│   ├── <recording>.json          #   preprocessed recording, one per job
│   └── motion/<recording>/       #   estimated motion
├── spikesorted/                  # raw spike sorting output, one folder per job
│   └── motion/<recording>/       #   motion estimated by the sorter, when available
├── postprocessed/                # SortingAnalyzer (Zarr) with the unit labels, one per sorted job
├── curated/                      # curated sorting, one folder per job
│   └── <recording>/curation.json
├── visualization_output.json     # links to the interactive visualizations, per job
├── processing.json               # processing steps, parameters and execution times
├── data_description.json         # the derived data asset (AIND metadata), plus the session's other metadata files
├── quality_control/              # quality control figures
├── quality_control.json          # quality control report
├── nwb/                          # NWB files, one per block/segment
└── provenance.json               # pipeline version, run settings, parameters
```

### Loading the results with SpikeInterface

`preprocessed/`: the preprocessed recording and the motion estimate.

```python
import spikeinterface as si
import spikeinterface.preprocessing as spre

recording_preprocessed = si.load(
    "path-to-preprocessed.json",
    base_folder="path-to-raw-data-parent"
)
motion_info = spre.load_motion_info("path-to-motion-folder")
```

`spikesorted/`: the raw spike sorting output.

```python
sorting_raw = si.load("path-to-spikesorted-folder")
```

`curated/`: the sorting after duplicate removal and curation, with the unit labels.

```python
sorting_curated = si.load("path-to-curated-folder")

default_qc = sorting_curated.get_property("default_qc")        # True/False for QC pass
decoder_label = sorting_curated.get_property("decoder_label")  # noise/MUA/SUA
```

`postprocessed/`: the `SortingAnalyzer` with all the extensions.

```python
sorting_analyzer = si.load("path-to-postprocessed-folder.zarr")

unit_locations = sorting_analyzer.get_extension("unit_locations").get_data()
qm = sorting_analyzer.get_extension("quality_metrics").get_data()
```

The `default_qc` and `decoder_label` properties are also included in the `SortingAnalyzer`:
`sorting_analyzer.get_sorting_property("default_qc")`.
