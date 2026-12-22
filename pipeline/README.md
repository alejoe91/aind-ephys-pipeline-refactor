# AllenNeuralDynamics/aind-ephys-pipeline-refactor

## Introduction

**aind-ephys-pipeline** is an electrophysiology analysis pipeline built with
[SpikeInterface](https://github.com/SpikeInterface/spikeinterface) and [Nextflow](https://www.nextflow.io/).
It takes an extracellular electrophysiology session (AIND, SpikeGLX, Open Ephys or NWB), splits it
into independent jobs per probe and shank, and runs
preprocessing, spike sorting (Kilosort2.5, Kilosort4, SpykingCircus2, Lupin or DARTsort), postprocessing,
curation, visualization, quality control and NWB export. Every step runs in a container with a pinned
copy of its code, so a pipeline version always produces the same processing. The pipeline runs with Docker,
Apptainer or Singularity.

## Pipeline summary

1. Input: a sample sheet with one row per session, several sessions per run (AIND on S3 read in place; local AIND, SpikeGLX, Open Ephys, NWB and SpikeInterface recordings staged into the tasks), with the streams to skip and an interval
2. Job dispatch: find the session's AP streams and split them into one job per shank and segment ([`aind-ephys-job-dispatch`](https://github.com/AllenNeuralDynamics/aind-ephys-job-dispatch))
3. Preprocessing: phase shift, highpass/bandpass filter, bad channel removal, common median reference or destriping, motion estimation ([`aind-ephys-preprocessing`](https://github.com/AllenNeuralDynamics/aind-ephys-preprocessing))
4. Spike sorting with the selected sorter: [Kilosort2.5](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-kilosort25), [Kilosort4](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-kilosort4) (default), [SpykingCircus2](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-spykingcircus2), [Lupin](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-lupin) or [DARTsort](https://github.com/AllenNeuralDynamics/aind-ephys-spikesort-dartsort)
5. Postprocessing: duplicate unit removal, waveforms, templates, amplitudes, locations, PCs, correlograms, template and quality metrics ([`aind-ephys-postprocessing`](https://github.com/AllenNeuralDynamics/aind-ephys-postprocessing))
6. Curation: quality-metric thresholds, UnitRefine and Bombcell unit classification (written into the analyzer), SLAy merge suggestions ([`aind-ephys-curation`](https://github.com/AllenNeuralDynamics/aind-ephys-curation))
7. Visualization: timeseries snippets, drift maps, motion plots and interactive sorting summaries ([`aind-ephys-visualization`](https://github.com/AllenNeuralDynamics/aind-ephys-visualization))
8. AIND metadata: processing.json, data_description.json and the visualization links, from small JSON files ([`aind-ephys-results-collector`](https://github.com/AllenNeuralDynamics/aind-ephys-results-collector)); every job's results are published as soon as they are ready
9. Quality control per job ([`aind-ephys-processing-qc`](https://github.com/AllenNeuralDynamics/aind-ephys-processing-qc))
10. Quality control collection ([`aind-ephys-qc-collector`](https://github.com/AllenNeuralDynamics/aind-ephys-qc-collector))
11. NWB ecephys export: session metadata, raw and/or LFP data ([`aind-ecephys-nwb`](https://github.com/AllenNeuralDynamics/aind-ecephys-nwb))
12. NWB units export: add the sorted units to the NWB files ([`aind-units-nwb`](https://github.com/AllenNeuralDynamics/aind-units-nwb))

Job dispatch runs once per session; steps 3 to 7 and 9 run in parallel, one task per job (shank and segment). A `provenance.json` with the pipeline version, the run settings
and the parameters used is written next to the results.

```mermaid
flowchart LR
    input[("Input<br/>sample sheet<br/>(AIND, SpikeGLX,<br/>Open Ephys, NWB)")]
    output[("Output<br/>results + QC + NWB<br/>+ provenance.json")]

    subgraph pipeline["main.nf (Nextflow)"]
        direction TB
        prep["1. Input<br/>2. Job dispatch<br/>3. Preprocessing"]
        sort["4. Spike sorting<br/>(KS2.5 / KS4 / SC2 / Lupin / DARTsort)"]
        post["5. Postprocessing<br/>6. Curation<br/>7. Visualization"]
        final["8. AIND metadata<br/>9-10. Quality control<br/>11-12. NWB export"]

        prep --> sort --> post --> final
    end

    profiles["Profiles<br/>docker / apptainer / singularity"]
    containers["Modules and containers<br/>aind-ephys-modules<br/>5 images on ghcr.io"]
    models["ML models<br/>UnitRefine classifiers<br/>(Hugging Face)"]

    input --> pipeline
    pipeline --> output
    profiles -.->|"executor + runtime"| pipeline
    containers -.->|"provide runtime"| pipeline
    models -.->|"used in curation"| pipeline

    classDef infra fill:#fff4e6,stroke:#ff9800,stroke-width:2px
    classDef data fill:#e8f5e9,stroke:#4caf50,stroke-width:3px
    class profiles,containers,models infra
    class input,output data
```

## Usage

> [!NOTE]
> The pipeline needs [Nextflow](https://www.nextflow.io/docs/latest/install.html) 25.10.4 or newer and a
> container runtime (Docker, Apptainer or Singularity). The Kilosort2.5, Kilosort4 and DARTsort sorters need an
> NVIDIA GPU.

Run the pipeline from a sample sheet (one row per session, with the streams to skip and the interval to work on; see
[docs/usage.md](docs/usage.md#input)) with Docker:

```bash
git clone https://github.com/AllenNeuralDynamics/aind-ephys-pipeline-refactor.git
cd aind-ephys-pipeline-refactor

nextflow run pipeline/main.nf \
    -profile docker \
    --input samplesheet.csv \
    -output-dir /path/to/results
```

The results go to `RESULTS_PATH`, or to `-output-dir` when given (see [docs/usage.md](docs/usage.md#running-the-pipeline)).
Choose the sorter with `--spikesorting.sorter` (`kilosort4` by default). Every parameter and its default is in
[`pipeline/assets/default_params.json`](pipeline/assets/default_params.json), one section per step as in the 1.5
pipeline, described in [`pipeline/nextflow_schema.json`](pipeline/nextflow_schema.json); override them with dotted
names on the command line (`--preprocessing.filter_type bandpass`) or with `-params-file my_params.json`. On Code
Ocean, every parameter is a field of the generated App Panel ([`.codeocean/app-panel.json`](.codeocean/app-panel.json)). There,
the session is the data asset mounted as `input` (read from `--input_url`), in the format `job_dispatch.input`, or the
sessions of the sample sheet CSV given in the optional `input` field.

For input layouts, profiles, parameters, compute resources and troubleshooting, see the
[usage documentation](docs/usage.md).

## Pipeline output

The results directory holds the collected preprocessing, spike sorting, postprocessing and curation outputs,
the visualizations, the quality control report, the NWB files and `provenance.json`.
See the [output documentation](docs/output.md) for details, and [CHANGELOG.md](CHANGELOG.md) for the release
history.

## Credits

aind-ephys-pipeline is developed and maintained by the
[Allen Institute for Neural Dynamics](https://alleninstitute.org/division/neural-dynamics/) (AIND).

The code of each step is the step's script in [`bin/`](bin). The UnitRefine classifiers used in curation are hosted by
[SpikeInterface on Hugging Face](https://huggingface.co/SpikeInterface).

## Contributions and support

If you would like to contribute to this pipeline, or if you find a bug or need help, please open an issue
on [GitHub](https://github.com/AllenNeuralDynamics/aind-ephys-pipeline-refactor/issues).

## Citations

If you use aind-ephys-pipeline for your analysis, please cite the tools it is built on:

- [SpikeInterface](https://github.com/SpikeInterface/spikeinterface)

  > Buccino AP, Hurwitz CL, Garcia S, Magland J, Siegle JH, Hurwitz R, Hennig MH. SpikeInterface, a unified
  > framework for spike sorting. eLife. 2020;9:e61834. doi: [10.7554/eLife.61834](https://doi.org/10.7554/eLife.61834)

- [Nextflow](https://www.nextflow.io/)

  > Di Tommaso P, Chatzou M, Floden EW, Barja PP, Palumbo E, Notredame C. Nextflow enables reproducible
  > computational workflows. Nat Biotechnol. 2017;35(4):316-319. doi: [10.1038/nbt.3820](https://doi.org/10.1038/nbt.3820)

- [nf-core](https://nf-co.re/) (pipeline layout and conventions)

  > Ewels PA, Peltzer A, Fillinger S, Patel H, Alneberg J, Wilm A, Garcia MU, Di Tommaso P, Nahnsen S. The
  > nf-core framework for community-curated bioinformatics pipelines. Nat Biotechnol. 2020;38(3):276-278.
  > doi: [10.1038/s41587-020-0439-x](https://doi.org/10.1038/s41587-020-0439-x)

- Spike sorters: cite the sorter you run
  - Kilosort2.5 and Kilosort4: [Kilosort](https://github.com/MouseLand/Kilosort)
    > Pachitariu M, Sridhar S, Pennington J, Stringer C. Spike sorting with Kilosort4. Nat Methods.
    > 2024;21:914-921. doi: [10.1038/s41592-024-02232-7](https://doi.org/10.1038/s41592-024-02232-7)
  - SpykingCircus2 and Lupin: implemented in [SpikeInterface](https://github.com/SpikeInterface/spikeinterface)
  - DARTsort: [DARTsort](https://github.com/cwindolf/dartsort)

- Curation tools
  - [UnitRefine](https://www.biorxiv.org/content/10.1101/2025.03.30.645770v1.full)
  - [Bombcell](https://zenodo.org/records/8172822)
  - [SLAy](https://www.biorxiv.org/content/10.1101/2025.06.20.660590v2)

- [NWB](https://www.nwb.org/) (Neurodata Without Borders) for the exported files
