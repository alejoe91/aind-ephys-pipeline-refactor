#!/usr/bin/env python
# spikesort_kilosort4 step of the AIND ephys pipeline
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import exit_codes
import argparse
import warnings

warnings.filterwarnings("ignore")
warnings.filterwarnings("ignore", category=DeprecationWarning)

# GENERAL IMPORTS
import sys
import numpy as np
from pathlib import Path
import shutil
import json
import time
from pprint import pprint
import logging
from datetime import datetime, timedelta

# SPIKEINTERFACE
import spikeinterface as si
import spikeinterface.extractors as se
import spikeinterface.sorters as ss
import spikeinterface.curation as sc

# AIND
from aind_data_schema.core.processing import DataProcess, ProcessStage
from aind_data_schema.components.identifiers import Code
from aind_data_schema_models.process_names import ProcessName


SORTER_NAME = "kilosort4"

def value(text):
    """A parameter value as given on the command line: null, true/false, a number, or text."""
    if text == "null":
        return None
    if text in ("true", "false"):
        return text == "true"
    for number in (int, float):
        try:
            return number(text)
        except ValueError:
            pass
    return text


def listval(values):
    """A list parameter; None when the list was given as null."""
    return None if values == [None] else values


cli = argparse.ArgumentParser(description="spikesort_kilosort4 step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--preprocessed", dest="preprocessed", nargs="+", required=True)
cli.add_argument("--binary", dest="binary", nargs="*", default=[])
# step parameters: one flag per value (defaults in nextflow.config)
cli.add_argument("--skip_motion_correction", type=value, required=True)
cli.add_argument("--min_drift_channels", type=value, required=True)
cli.add_argument("--sorter.batch_size", type=value, required=True)
cli.add_argument("--sorter.nblocks", type=value, required=True)
cli.add_argument("--sorter.Th_universal", type=value, required=True)
cli.add_argument("--sorter.Th_learned", type=value, required=True)
cli.add_argument("--sorter.artifact_threshold", type=value, required=True)
cli.add_argument("--sorter.max_channel_distance", type=value, required=True)
cli.add_argument("--sorter.clear_cache", type=value, required=True)
cli.add_argument("--sorter.use_binary_file", type=value, required=True)
cli.add_argument("--raise_if_fails", type=value, required=True)
cli.add_argument("--global_job_kwargs.chunk_duration", type=value, required=True)
cli.add_argument("--global_job_kwargs.progress_bar", type=value, required=True)
cli.add_argument("--global_job_kwargs.mp_context", type=value, required=True)
cli.add_argument("--n-jobs", dest="n_jobs", type=int, required=True)   # the task's CPUs (Nextflow task.cpus)
cli.add_argument("--pipeline-url", dest="pipeline_url", required=True)   # recorded as the code URL in the processing metadata
cli.add_argument("--pipeline-version", dest="pipeline_version", required=True)   # recorded as the code version
cli_args = cli.parse_args()

# Nextflow stages every input into the task directory; outputs are written there too
data_folder = Path(".")
results_folder = Path(".")
scratch_folder = Path("scratch")
scratch_folder.mkdir(exist_ok=True)


def read_kilosort4_motion(sorter_output_folder: str | Path, recording: si.BaseRecording | None = None) -> si.Motion:
    """Reads the motion information from a Kilosort4 output folder and returns a Motion object.

    Parameters
    ----------
    sorter_output_folder: str or Path
        The path to the Kilosort4 output folder.
    recording: BaseRecording, optional
        The recording object. If provided, the temporal bins will be estimated based on the recording's
        start and end times. If not provided, the temporal bins will be estimated based on the number
        of batches in the ops file.

    Returns
    -------
    Motion
        A Motion object containing the displacement, temporal bins, and spatial bins.

    """
    sorter_output_folder = Path(sorter_output_folder)
    ops_file = sorter_output_folder / "ops.npy"
    if not ops_file.is_file():
        raise FileNotFoundError("'ops.npy' file not found!")
    ops = np.load(ops_file, allow_pickle=True).item()
    yblk = ops.get("yblk")
    dshift = ops.get("dshift")
    if yblk is None or dshift is None:
        warnings.warn("'yblk' and 'dshift' fields not found in ops file!")
        return None
    displacement = dshift
    spatial_bins_um = yblk
    # estimate temporal bins
    batch_size = ops["batch_size"]
    fs = ops["fs"]
    t_bin = batch_size / fs
    if recording is not None:
        t_start = recording.get_start_time()
        t_end = recording.get_end_time()
        temporal_bins_s = np.linspace(t_start + t_bin / 2, t_end - t_bin / 2, displacement.shape[0])
    else:
        temporal_bins_s = np.arange(displacement.shape[0]) * t_bin + t_bin / 2

    motion = si.Motion(displacement=displacement, temporal_bins_s=temporal_bins_s, spatial_bins_um=spatial_bins_um)
    return motion


def run() -> None:
    """Entrypoint for the spike sorting step."""
    args = vars(cli_args)
    global_job_kwargs = {k: args[f"global_job_kwargs.{k}"] for k in ("chunk_duration", "progress_bar", "mp_context")}
    spikesorting_params = {
        "job_kwargs": {},
        "raise_if_fails": args["raise_if_fails"],
        "skip_motion_correction": args["skip_motion_correction"],
        "min_drift_channels": args["min_drift_channels"],
        "sorter": {
            "batch_size": args["sorter.batch_size"],
            "nblocks": args["sorter.nblocks"],
            "Th_universal": args["sorter.Th_universal"],
            "Th_learned": args["sorter.Th_learned"],
            "artifact_threshold": args["sorter.artifact_threshold"],
            "max_channel_distance": args["sorter.max_channel_distance"],
            "clear_cache": args["sorter.clear_cache"],
            "use_binary_file": args["sorter.use_binary_file"],
        },
    }

    SKIP_MOTION_CORRECTION = spikesorting_params.get("skip_motion_correction", False)
    RAISE_IF_FAILS = spikesorting_params.get("raise_if_fails", True)
    MIN_DRIFT_CHANNELS = int(spikesorting_params.get("min_drift_channels", 96))
    N_JOBS = spikesorting_params.get("n_jobs", -1)
    N_JOBS = float(N_JOBS) if isinstance(N_JOBS, str) and N_JOBS.startswith("0.") else int(N_JOBS)

    # parallel jobs: the task's CPUs
    N_JOBS = cli_args.n_jobs

    # setup logging before any other logging call
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")

    logging.info("Begin processing...", extra={"event_type": "stage_start"})

    data_process_prefix = "data_process_spikesorting"

    job_kwargs = {**global_job_kwargs, **spikesorting_params.get("job_kwargs", {})}
    job_kwargs["n_jobs"] = N_JOBS
    si.set_global_job_kwargs(**job_kwargs)

    sorter_params = spikesorting_params["sorter"]

    ####### SPIKESORTING ########
    logging.info(f"\n\nSPIKE SORTING WITH {SORTER_NAME.upper()}\n")
    logging.info(f"\tRAISE_IF_FAILS: {RAISE_IF_FAILS}")
    logging.info(f"\tSKIP_MOTION_CORRECTION: {SKIP_MOTION_CORRECTION}")
    logging.info(f"\tMIN_DRIFT_CHANNELS: {MIN_DRIFT_CHANNELS}")
    logging.info(f"\tN_JOBS: {N_JOBS}")

    sorting_params = None

    si.set_global_job_kwargs(**job_kwargs)
    t_sorting_start_all = time.perf_counter()

    preprocessed_folder = data_folder

    # try results here
    spikesorted_raw_output_folder = scratch_folder / "spikesorted_raw"
    spikesorting_data_processes = []

    preprocessed_folders = [p for p in map(Path, cli_args.preprocessed) if p.is_dir() and "preprocessed_" in p.name]
    for recording_folder in preprocessed_folders:
        datetime_start_sorting = datetime.now()
        t_sorting_start = time.perf_counter()
        spikesorting_notes = ""

        recording_name = ("_").join(recording_folder.name.split("_")[1:])
        binary_json_file = preprocessed_folder / f"binary_{recording_name}.json"
        binary_pickle_file = preprocessed_folder / f"binary_{recording_name}.pkl"
        sorting_output_folder = results_folder / f"spikesorted_{recording_name}"
        motion_output_folder = results_folder / f"spikesortedmotion_{recording_name}"
        sorting_output_process_json = results_folder / f"{data_process_prefix}_{recording_name}.json"

        logging.info(f"Sorting recording: {recording_name}")
        try:
            if binary_json_file.is_file():
                logging.info(f"Loading recording from binary JSON")
                recording = exit_codes.retry_transient(si.load, binary_json_file, base_folder=preprocessed_folder)
            elif binary_pickle_file.is_file():
                logging.info(f"Loading recording from binary PKL")
                recording = exit_codes.retry_transient(si.load, binary_pickle_file, base_folder=preprocessed_folder)
            else:
                recording = exit_codes.retry_transient(si.load, recording_folder)
            logging.info(recording)
        except Exception as e:
            exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
            logging.info(f"Skipping spike sorting for {recording_name}.")
            # create an empty result file (needed for pipeline)
            sorting_output_folder.mkdir(parents=True, exist_ok=True)
            error_file = sorting_output_folder / "error.txt"
            error_file.write_text(f"Could not load preprocessed recording: {e}")
            continue

        # we need to concatenate segments for KS
        split_segments = False
        if recording.get_num_segments() > 1:
            logging.info("Concatenating multi-segment recording")
            recording = si.concatenate_recordings([recording])
            split_segments = True

        if recording.get_num_channels() < MIN_DRIFT_CHANNELS:
            logging.info("Drift correction not enabled due to low number of channels")
            sorter_params["do_correction"] = False

        if SKIP_MOTION_CORRECTION:
            logging.info("Drift correction disabled")
            sorter_params["do_correction"] = False

        # run ks4
        try:
            logging.disable(logging.CRITICAL)
            sorting = ss.run_sorter(
                SORTER_NAME,
                recording,
                folder=spikesorted_raw_output_folder / recording_name,
                verbose=False,
                delete_output_folder=False,
                remove_existing_folder=True,
                **sorter_params,
            )
            logging.disable(logging.NOTSET)
            logging.info(f"\tRaw sorting output: {sorting}")
            n_original_units = int(len(sorting.unit_ids))
            spikesorting_notes += f"\n- KS4 found {n_original_units} units, "
            if sorting_params is None:
                sorting_params = sorting.sorting_info["params"]

            # read KS motion
            motion = None
            if sorter_params.get("do_correction", True):   # True: the sorter's default
                motion = read_kilosort4_motion(
                    spikesorted_raw_output_folder / recording_name / "sorter_output",
                    recording=recording
                )

            # safe delete the output folder
            try:
                shutil.rmtree(spikesorted_raw_output_folder / recording_name / "sorter_output")
            except Exception as e:
                logging.info(f"\tError deleting sorter output folder: {e}")

            # remove empty units
            sorting = sorting.remove_empty_units()
            # remove spikes beyond num_Samples (if any)
            sorting = sc.remove_excess_spikes(sorting=sorting, recording=recording)
            n_non_empty_units = int(len(sorting.unit_ids))
            n_empty_units = n_original_units - n_non_empty_units
            # save params in output
            sorting_outputs = dict(empty_units=n_empty_units)
            logging.info(f"\tSorting output without empty units: {sorting}")
            spikesorting_notes += f"{len(sorting.unit_ids)} after removing empty templates.\n"

            # split back to get original segments
            if split_segments:
                logging.info("Splitting sorting into multiple segments")
                sorting = si.split_sorting(sorting, recording)

            # save results
            logging.info(f"\tSaving results to {sorting_output_folder}")
            sorting = sorting.save(folder=sorting_output_folder)
            shutil.copy(
                spikesorted_raw_output_folder / recording_name / "spikeinterface_log.json", sorting_output_folder
            )
            if motion is not None:
                motion.save(folder=motion_output_folder)
        except Exception as e:
            exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
            log_file = spikesorted_raw_output_folder / recording_name / "spikeinterface_log.json"
            with open(log_file, "r") as f:
                spike_sorter_log = json.load(f)
            logging.info("\n\tSPIKE SORTING FAILED!\nError log:\n")
            pprint(spike_sorter_log)
            if RAISE_IF_FAILS:
                raise   # a failed sorting fails the task; bin/exit_codes.py gives its exit code
            # save log to results; error.txt makes the module report the job as 'skipped'
            sorting_output_folder.mkdir(parents=True, exist_ok=True)
            shutil.copy(log_file, sorting_output_folder)
            (sorting_output_folder / "error.txt").write_text(f"Spike sorting failed: {e}")
            sorting_outputs = dict()
            sorting_params = dict()

        t_sorting_end = time.perf_counter()
        elapsed_time_sorting = np.round(t_sorting_end - t_sorting_start, 2)

        spikesorting_process = DataProcess(
            process_type=ProcessName.SPIKE_SORTING,
            stage=ProcessStage.PROCESSING,
            name="Spike sorting",
            experimenters=["AIND Pipeline"],
            code=Code(
                url=cli_args.pipeline_url,
                version=cli_args.pipeline_version,
                parameters=sorting_params
            ),
            start_date_time=datetime_start_sorting,
            end_date_time=datetime_start_sorting + timedelta(seconds=np.floor(elapsed_time_sorting)),
            output_path=str(results_folder),
            output_parameters=sorting_outputs,
            notes=spikesorting_notes,
        )
        with open(sorting_output_process_json, "w") as f:
            f.write(spikesorting_process.model_dump_json(indent=3))

    t_sorting_end_all = time.perf_counter()
    elapsed_time_sorting_all = np.round(t_sorting_end_all - t_sorting_start_all, 2)
    logging.info(f"SPIKE SORTING time: {elapsed_time_sorting_all}s")
    logging.info("Pipeline stage completed", extra={"event_type": "stage_complete"})


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
