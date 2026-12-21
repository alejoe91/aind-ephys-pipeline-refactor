#!/usr/bin/env python
# postprocessing step of the AIND ephys pipeline
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import exit_codes
import argparse
import warnings

warnings.filterwarnings("ignore")

# GENERAL IMPORTS
import os

# this is needed to limit the number of scipy threads
# and let spikeinterface handle parallelization
os.environ["OPENBLAS_NUM_THREADS"] = "1"
# numba's threads (correlograms, template similarity) sized by the task's CPUs instead of every core of the host;
# read before numba is imported (by spikeinterface), which fixes its thread pool size at import
_task_cpus = argparse.ArgumentParser(add_help=False)
_task_cpus.add_argument("--n-jobs", dest="n_jobs", type=int)
os.environ["NUMBA_NUM_THREADS"] = str(max(1, _task_cpus.parse_known_args()[0].n_jobs or 1))

import sys
import numpy as np
from pathlib import Path
import shutil
import json
import time
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta
from threadpoolctl import threadpool_limits

# SPIKEINTERFACE
import spikeinterface as si
import spikeinterface.preprocessing as spre
import spikeinterface.postprocessing as spost
import spikeinterface.curation as sc

from spikeinterface.core.core_tools import check_json

# AIND
from aind_data_schema.core.processing import DataProcess, ProcessStage
from aind_data_schema.components.identifiers import Code
from aind_data_schema_models.process_names import ProcessName


cli = argparse.ArgumentParser(description="postprocessing step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--session", dest="session", required=True)
cli.add_argument("--job", dest="job", nargs="+", required=True)
cli.add_argument("--preprocessed", dest="preprocessed", nargs="+", required=True)
cli.add_argument("--binary", dest="binary", nargs="*", default=[])
cli.add_argument("--motion", dest="motion", nargs="*", default=[])
cli.add_argument("--spikesorted", dest="spikesorted", nargs="+", required=True)
cli.add_argument("--params", dest="params", required=True)   # this step's parameters (params.json written by the module)
cli.add_argument("--n-jobs", dest="n_jobs", type=int, required=True)   # the task's CPUs (Nextflow task.cpus)
cli.add_argument("--pipeline-url", dest="pipeline_url", required=True)   # recorded as the code URL in the processing metadata
cli.add_argument("--pipeline-version", dest="pipeline_version", required=True)   # recorded as the code version
cli_args = cli.parse_args()

# Nextflow stages every input into the task directory; outputs are written there too
data_folder = Path(".")


@contextmanager
def timed(step):
    """Log how long a step of one recording's postprocessing took."""
    t_start = time.perf_counter()
    yield
    logging.info(f"\t\tTIME {step}: {time.perf_counter() - t_start:.1f} s")


def log_extension_times(sorting_analyzer, extension_names):
    """Log each computed extension's own runtime (recorded by SpikeInterface); the extensions computed in one shared
    pass over the recording (spike amplitudes, spike locations, amplitude scalings) carry that pass's runtime."""
    for name in extension_names:
        ext = sorting_analyzer.get_extension(name)
        if ext is None or ext.run_info.get("runtime_s") is None:
            continue
        shared = " (shared pass over the recording)" if getattr(ext, "use_nodepipeline", False) else ""
        logging.info(f"\t\tTIME   {name}: {ext.run_info['runtime_s']:.1f} s{shared}")
results_folder = Path(".")
scratch_folder = Path("scratch")
scratch_folder.mkdir(exist_ok=True)

def run() -> None:
    """Entrypoint for the postprocessing step."""
    with open(cli_args.params, "r") as f:
        full_params = json.load(f)
    postprocessing_params = full_params["postprocessing"]
    motion_correction_params = full_params["preprocessing"]["motion_correction"]

    USE_MOTION_CORRECTED = postprocessing_params.pop("use_motion_corrected", False)
    N_JOBS = postprocessing_params.pop("n_jobs", -1)
    N_JOBS = int(N_JOBS) if not str(N_JOBS).startswith("0.") else float(N_JOBS)
    MAX_SPIKES_PER_UNIT = postprocessing_params.pop("max_spikes_per_unit", None)
    ADDITIONAL_EXTENSIONS = postprocessing_params.pop("additional_extensions", None)
    if ADDITIONAL_EXTENSIONS == "all":
        ADDITIONAL_EXTENSIONS = None
    if MAX_SPIKES_PER_UNIT is not None:
        postprocessing_params.setdefault("extensions", {}).setdefault("random_spikes", {})[
            "max_spikes_per_unit"
        ] = int(MAX_SPIKES_PER_UNIT)

    # parallel jobs, sized by the task's CPUs: a fraction of them, all of them (-1), or at most them
    TASK_CPUS = cli_args.n_jobs
    if isinstance(N_JOBS, float):
        N_JOBS = int(N_JOBS * TASK_CPUS)
    elif N_JOBS == -1:
        N_JOBS = TASK_CPUS
    elif TASK_CPUS < N_JOBS:
        N_JOBS = TASK_CPUS

    ecephys_session_folders = [
        # not staged when the session has no metadata files (e.g. NWB input)
        p for p in map(Path, [cli_args.session]) if p.is_dir() and ("ecephys" in p.name.lower() or "behavior" in p.name.lower())
    ]
    ecephys_session_folder = None
    if len(ecephys_session_folders) == 1:
        ecephys_session_folder = ecephys_session_folders[0]

    # setup logging before any other logging call
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")

    logging.info("Begin processing...", extra={"event_type": "stage_start"})
    logging.info(f"Running postprocessing with the following parameters:")
    logging.info(f"\tUSE_MOTION_CORRECTED: {USE_MOTION_CORRECTED}")
    logging.info(f"\tMAX_SPIKES_PER_UNIT: {MAX_SPIKES_PER_UNIT}")
    logging.info(f"\tADDITIONAL_EXTENSIONS: {ADDITIONAL_EXTENSIONS}")
    logging.info(f"\tN_JOBS: {N_JOBS} (numba threads: {os.environ['NUMBA_NUM_THREADS']})")

    data_process_prefix = "data_process_postprocessing"

    job_kwargs = {**full_params["global_job_kwargs"], **postprocessing_params.pop("job_kwargs", {})}
    job_kwargs["n_jobs"] = N_JOBS
    si.set_global_job_kwargs(**job_kwargs)

    sparsity_params = postprocessing_params.pop("sparsity")

    ####### POSTPROCESSING ########
    logging.info("\nPOSTPROCESSING")
    t_postprocessing_start_all = time.perf_counter()

    preprocessed_folder = data_folder
    spikesorted_folder = data_folder

    preprocessed_folders = [p for p in map(Path, cli_args.preprocessed) if p.is_dir() and "preprocessed_" in p.name]

    # load job json files
    job_config_json_files = [p for p in map(Path, cli_args.job) if p.suffix == ".json" and "job" in p.name]
    logging.info(f"Found {len(job_config_json_files)} json configurations")

    if len(job_config_json_files) > 0:
        recording_names = []
        for json_file in job_config_json_files:
            with open(json_file, "r") as f:
                config = json.load(f)
            recording_name = config["recording_name"]
            assert (
                preprocessed_folder / f"preprocessed_{recording_name}"
            ).is_dir(), f"Preprocessed folder for {recording_name} not found!"
            recording_names.append(recording_name)
    else:
        recording_names = [("_").join(p.name.split("_")[1:]) for p in preprocessed_folders]

    for recording_name in recording_names:
        datetime_start_postprocessing = datetime.now()
        t_postprocessing_start = time.perf_counter()
        postprocessing_notes = ""
        binary_json_file = preprocessed_folder / f"binary_{recording_name}.json"
        preprocessed_stem = f"preprocessed_{recording_name}"
        motion_folder = preprocessed_folder / f"motion_{recording_name}"

        logging.info(f"\tProcessing {recording_name}")
        postprocessing_output_process_json = results_folder / f"{data_process_prefix}_{recording_name}.json"
        postprocessing_output_folder = results_folder / f"postprocessed_{recording_name}.zarr"

        try:
            recording_bin = None
            if binary_json_file.is_file():
                recording_bin = exit_codes.retry_transient(si.load, binary_json_file, base_folder=preprocessed_folder)
                logging.info(f"\tLoaded binary recording from JSON")
            else:
                recording_bin = exit_codes.retry_transient(si.load, preprocessed_folder / f"preprocessed_{recording_name}")
            recording_lazy = None
            for suffix in [".json", ".pkl"]:
                preprocessed_file = preprocessed_folder / f"{preprocessed_stem}{suffix}"
                if preprocessed_file.is_file():
                    try:
                        recording_lazy = exit_codes.retry_transient(si.load, preprocessed_file, base_folder=data_folder)
                        logging.info(f"\tLoaded lazy recording from {suffix[1:]}")
                        break
                    except Exception as e:
                        exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                        pass
            if recording_lazy is None:
                logging.info("\tCould not load lazy preprocessed recording")
        except Exception as e:
            exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
            logging.info(f"Spike sorting skipped on {recording_name}. Skipping postprocessing.")
            # create an empty result file (needed for pipeline)
            postprocessing_output_folder.mkdir()
            mock_array = np.array([], dtype=bool)
            np.save(postprocessing_output_folder / "placeholder.npy", mock_array)
            continue

        has_motion = motion_folder.is_dir()
        if USE_MOTION_CORRECTED:
            if not has_motion:
                logging.info("\tMotion not computed or failed: skipping motion correction")
            elif motion_correction_params["apply"]:
                logging.info("\tRecording is already interpolated")
            elif recording_bin.get_num_segments() > 1:
                logging.warning("\tMotion was estimated on concatenated segments: skipping motion correction")
            else:
                from spikeinterface.sortingcomponents.motion import interpolate_motion

                logging.info("\tCorrecting for motion prior to postprocessing")
                motion = spre.load_motion_info(motion_folder)["motion"]
                interpolate_motion_kwargs = motion_correction_params.get("interpolate_motion_kwargs", {})
                recording_bin = interpolate_motion(
                    spre.astype(recording_bin, "float32"),
                    motion=motion,
                    **interpolate_motion_kwargs
                )
                if recording_lazy is not None:
                    recording_lazy = interpolate_motion(
                        spre.astype(recording_lazy, "float32"),
                        motion=motion,
                        **interpolate_motion_kwargs
                    )

        sorted_folder = spikesorted_folder / f"spikesorted_{recording_name}"
        if not sorted_folder.is_dir():
            raise FileNotFoundError(f"Spike sorted data for {recording_name} not found!")

        try:
            sorting = exit_codes.retry_transient(si.load, sorted_folder)
        except Exception as e:
            exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
            logging.info(f"Spike sorting failed on {recording_name}. Skipping postprocessing")
            # create an empty result file (needed for pipeline)
            postprocessing_output_folder.mkdir()
            mock_array = np.array([], dtype=bool)
            np.save(postprocessing_output_folder / "placeholder.npy", mock_array)
            continue
        logging.info(f"\t\tTIME loading the recording and sorting: {time.perf_counter() - t_postprocessing_start:.1f} s")

        # First, we create a full sorting analyzer with the binary recording and all units,
        # this is needed to compute sparsity and some extensions that are needed for de-duplication
        # (e.g. random_spikes and templates)
        logging.info(f"\tCreating sorting analyzer")
        return_in_uV = postprocessing_params.get("return_in_uV", True)
        with timed("full sorting analyzer (sparsity)"):
            sorting_analyzer_full = si.create_sorting_analyzer(
                sorting=sorting, recording=recording_bin, sparse=True, return_in_uV=return_in_uV, **sparsity_params
            )

        # now postprocess
        # an extension set to null is not computed
        extension_dict = {name: ext for name, ext in postprocessing_params.get("extensions", {}).items() if ext is not None}
        required_extensions = ["random_spikes", "templates"]
        for req in required_extensions:
            if req not in extension_dict:
                raise ValueError(
                    f"'{req}' extension is required postprocessing and downstream steps, but not found in parameters"
                )
        extensions_for_duplication = {ext: extension_dict[ext] for ext in required_extensions}
        if postprocessing_params.get("duplicate_threshold") is not None:
            with timed("de-duplication (random spikes, templates, redundant units)"):
                sorting_analyzer_full.compute(extensions_for_duplication)
                sorting_deduplicated = sc.remove_redundant_units(
                    sorting_analyzer_full, duplicate_threshold=postprocessing_params["duplicate_threshold"]
                )
            logging.info(
                f"\tNumber of original units: {len(sorting.unit_ids)} -- "
                f"Number of units after de-duplication: {len(sorting_deduplicated.unit_ids)}"
            )
            n_duplicated = int(len(sorting.unit_ids) - len(sorting_deduplicated.unit_ids))
            postprocessing_notes += f"\n- Removed {n_duplicated} duplicated units.\n"
            deduplicated_unit_ids = sorting_deduplicated.unit_ids
            deduplicated_unit_indices = sorting.ids_to_indices(deduplicated_unit_ids)

            full_sparsity = sorting_analyzer_full.sparsity
            sparsity = si.ChannelSparsity(
                mask=full_sparsity.mask[deduplicated_unit_indices, :],
                channel_ids=full_sparsity.channel_ids,
                unit_ids=deduplicated_unit_ids,
            )
        else:
            logging.info(f"\tSkipping de-duplication")
            sorting_deduplicated = sorting
            sparsity = sorting_analyzer_full.sparsity
            n_duplicated = 0

        if recording_lazy is not None:
            recording = recording_lazy
            recording_tmp = recording_bin
        else:
            recording = recording_bin
            recording_tmp = None

        # Create a sorting analyzer in binary_folder in scratch
        # this prevents issues with shared memory sizes
        with timed("sorting analyzer"):
            sorting_analyzer = si.create_sorting_analyzer(
                sorting=sorting_deduplicated,
                recording=recording,
                # format="zarr",
                # folder=postprocessing_output_folder,
                format="binary_folder",
                folder=scratch_folder / "tmp_analyzer",
                sparse=True,
                return_scaled=return_in_uV,
                sparsity=sparsity,
            )

        if recording_tmp is not None:
            logging.info(f"\tSetting temporary binary recording")
            sorting_analyzer.set_temporary_recording(recording_tmp)

        # Now compute all extensions
        # quality metrics are computed separately at the end, for better logging and error handling
        quality_metrics_ext_params = extension_dict.pop("quality_metrics", None)

        ALWAYS_COMPUTE = ["unit_locations", "correlograms", "noise_levels", "template_metrics", "template_similarity"]
        ALWAYS_COMPUTE += required_extensions
        if ADDITIONAL_EXTENSIONS is not None:
            # remove all extensions not listed
            additional_extensions = ADDITIONAL_EXTENSIONS.split(",")
            for ext_name in list(extension_dict.keys()):
                if ext_name in ALWAYS_COMPUTE:
                    # always compute these
                    continue
                if ext_name not in additional_extensions:
                    extension_dict.pop(ext_name)


        # principal components are computed on their own, in this process with one math-library thread: with several
        # jobs, SpikeInterface starts a new pool of worker processes for every unit to fit its channels' PCA models,
        # which took most of its time (13 min for 626 units at 16 jobs); one job with one thread gives identical
        # results (the workers also use one thread each) and was 6.7x faster in a local benchmark
        pca_params = extension_dict.get("principal_components")
        other_extensions = {name: ext for name, ext in extension_dict.items() if name != "principal_components"}

        if len(other_extensions) > 0:
            logging.info(f"\tComputing postprocessing extensions: {list(other_extensions.keys())}")
            with timed("extensions"):
                sorting_analyzer.compute(other_extensions)
            log_extension_times(sorting_analyzer, other_extensions)

        if pca_params is not None:
            logging.info("\tComputing principal components (1 job, 1 thread)")
            with timed("principal_components"), threadpool_limits(limits=1):
                sorting_analyzer.compute("principal_components", **pca_params, n_jobs=1)

        if quality_metrics_ext_params is not None:
            logging.info("\tComputing quality metrics")
            with timed("quality metrics"):
                _ = sorting_analyzer.compute("quality_metrics", **quality_metrics_ext_params)

        # save as zarr and delete tmp_analyzer
        logging.info("\tSaving SortingAnalyzer to zarr")
        with timed("saving to zarr"):
            sorting_analyzer = sorting_analyzer.save_as(format="zarr", folder=postprocessing_output_folder)
        try:
            shutil.rmtree(scratch_folder / "tmp_analyzer")
        except:
            logging.info("Failed to delete temporary analyzer folder in scratch")

        t_postprocessing_end = time.perf_counter()
        elapsed_time_postprocessing = np.round(t_postprocessing_end - t_postprocessing_start, 2)

        # save params in output
        postprocessing_params["recording_name"] = recording_name
        postprocessing_outputs = dict(duplicated_units=n_duplicated)

        postprocessing_process = DataProcess(
            process_type=ProcessName.EPHYS_POSTPROCESSING,
            stage=ProcessStage.PROCESSING,
            name="Ephys postprocessing",
            experimenters=["AIND Pipeline"],
            code=Code(
                url=cli_args.pipeline_url,
                version=cli_args.pipeline_version,
                parameters=postprocessing_params
            ),
            start_date_time=datetime_start_postprocessing,
            end_date_time=datetime_start_postprocessing + timedelta(seconds=np.floor(elapsed_time_postprocessing)),
            output_path=str(results_folder),
            output_parameters=postprocessing_outputs,
            notes=postprocessing_notes,
        )
        with open(postprocessing_output_process_json, "w") as f:
            f.write(postprocessing_process.model_dump_json(indent=3))

        # copy data_description and subject json
        if ecephys_session_folder is not None:
            metadata_json_files = [p for p in ecephys_session_folder.iterdir() if p.suffix == ".json"]
            for metadata_file in metadata_json_files:
                if "data_description" in metadata_file.name or "subject" in metadata_file.name:
                    shutil.copy(metadata_file, results_folder / f"postprocessing_{recording_name}_{metadata_file.name}")

    t_postprocessing_end_all = time.perf_counter()
    elapsed_time_postprocessing_all = np.round(t_postprocessing_end_all - t_postprocessing_start_all, 2)
    logging.info(f"POSTPROCESSING time: {elapsed_time_postprocessing_all}s")
    logging.info("Pipeline stage completed", extra={"event_type": "stage_complete"})


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
