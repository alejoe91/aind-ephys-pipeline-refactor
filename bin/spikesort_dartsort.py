#!/usr/bin/env python
# spikesort_dartsort step of the AIND ephys pipeline
# MIT License, Copyright (c) 2026 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import exit_codes
import argparse
import warnings

warnings.filterwarnings("ignore")
warnings.filterwarnings("ignore", category=DeprecationWarning)

# GENERAL IMPORTS
import os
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
import spikeinterface.preprocessing as spre
import spikeinterface.sorters as ss
import spikeinterface.curation as sc
from spikeinterface.sortingcomponents.motion import InterpolateMotionRecording

# AIND
from aind_data_schema.core.processing import DataProcess, ProcessStage
from aind_data_schema.components.identifiers import Code
from aind_data_schema_models.process_names import ProcessName


SORTER_NAME = "dartsort"


# dartsort reads the binary in several full passes. With SpikeInterface's per-chunk mmap, a recording larger than
# the container memory limit fills the page cache and the sort stalls on reclaim. Read each chunk with os.preadv
# and drop it from the page cache instead, as `cache=False` does in SpikeInterface PR #4969.
# shortcut: replaces get_traces wholesale, remove once SpikeInterface ships `cache=False` and use set_cache(False).
def _patch_binary_reader_no_cache():
    from spikeinterface.core.binaryrecordingextractor import BinaryRecordingSegment

    def get_traces(self, start_frame=None, end_frame=None, channel_indices=None):
        start_frame = 0 if start_frame is None else int(start_frame)
        end_frame = self.num_samples if end_frame is None else int(end_frame)
        num_frames = end_frame - start_frame
        traces = np.empty(num_frames * self.num_channels, dtype=self.dtype)
        buffer = memoryview(traces).cast("B")
        start_byte = self.file_offset + start_frame * self.bytes_per_sample
        fd = self.file.fileno()
        num_read = 0
        while num_read < buffer.nbytes:  # a single read can return fewer bytes than requested
            n = os.preadv(fd, [buffer[num_read:]], start_byte + num_read)
            if not n:
                raise EOFError(f"Unexpected end of file {self.file_path} at byte {start_byte + num_read}")
            num_read += n
        os.posix_fadvise(fd, start_byte, buffer.nbytes, os.POSIX_FADV_DONTNEED)
        traces.flags.writeable = False  # read-only, like the mmap path
        if self.time_axis == 0:
            traces = traces.reshape(num_frames, self.num_channels)
        else:
            traces = traces.reshape(self.num_channels, num_frames).T
        if channel_indices is not None:
            traces = traces[:, channel_indices]
        return traces

    BinaryRecordingSegment.get_traces = get_traces


_patch_binary_reader_no_cache()

MOTION_CORRECTION_SUPPORTED = True  # set to True if the sorter supports motion correction
MOTION_CORRECTION_PARAM_NAME = "do_motion_estimation"  # set to the actual parameter name used by the sorter to enable/disable motion correction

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


cli = argparse.ArgumentParser(description="spikesort_dartsort step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--preprocessed", dest="preprocessed", nargs="+", required=True)
cli.add_argument("--binary", dest="binary", nargs="*", default=[])
cli.add_argument("--motion", dest="motion", nargs="*", default=[])
# step parameters: one flag per value (defaults in nextflow.config)
cli.add_argument("--sorter.preprocessing", type=value, required=True)
cli.add_argument("--sorter.work_in_tmpdir", type=value, required=True)
cli.add_argument("--sorter.copy_recording_to_tmpdir", type=value, required=True)
cli.add_argument("--sorter.tmpdir_parent", type=value, required=True)
cli.add_argument("--sorter.voltage_threshold", type=value, required=True)
cli.add_argument("--skip_motion_correction", type=value, required=True)
cli.add_argument("--min_drift_channels", type=value, required=True)
cli.add_argument("--raise_if_fails", type=value, required=True)
cli.add_argument("--use_preprocessing_motion", type=value, required=True)
cli.add_argument("--preprocessing.motion_correction.apply", type=value, required=True)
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


def run() -> None:
    """Entrypoint for the spike sorting step."""
    args = vars(cli_args)
    global_job_kwargs = {k: args[f"global_job_kwargs.{k}"] for k in ("chunk_duration", "progress_bar", "mp_context")}
    spikesorting_params = {
        "job_kwargs": {},
        "skip_motion_correction": args["skip_motion_correction"],
        "min_drift_channels": args["min_drift_channels"],
        "raise_if_fails": args["raise_if_fails"],
        "use_preprocessing_motion": args["use_preprocessing_motion"],
        "sorter": {
            "preprocessing": args["sorter.preprocessing"],
            "work_in_tmpdir": args["sorter.work_in_tmpdir"],
            "copy_recording_to_tmpdir": args["sorter.copy_recording_to_tmpdir"],
            "tmpdir_parent": args["sorter.tmpdir_parent"],
            "voltage_threshold": args["sorter.voltage_threshold"],
        },
    }
    motion_correction_params = {"apply": args["preprocessing.motion_correction.apply"]}

    SKIP_MOTION_CORRECTION = spikesorting_params.pop("skip_motion_correction", False)
    RAISE_IF_FAILS = spikesorting_params.pop("raise_if_fails", True)
    MIN_DRIFT_CHANNELS = int(spikesorting_params.pop("min_drift_channels", 64))
    USE_PREPROCESSING_MOTION = spikesorting_params.pop("use_preprocessing_motion", True)

    # parallel jobs: the task's CPUs
    N_JOBS = cli_args.n_jobs

    # setup logging before any other logging call
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")
    
    logging.info("Begin processing...", extra={"event_type": "stage_start"})

    data_process_prefix = "data_process_spikesorting"

    job_kwargs = {**global_job_kwargs, **spikesorting_params.pop("job_kwargs", {})}
    job_kwargs["n_jobs"] = N_JOBS
    si.set_global_job_kwargs(**job_kwargs)

    sorter_params = spikesorting_params["sorter"]

    ####### SPIKESORTING ########
    logging.info(f"\n\nSPIKE SORTING WITH {SORTER_NAME.upper()}\n")
    logging.info(f"\tRAISE_IF_FAILS: {RAISE_IF_FAILS}")
    logging.info(f"\tSKIP_MOTION_CORRECTION: {SKIP_MOTION_CORRECTION}")
    logging.info(f"\tMIN_DRIFT_CHANNELS: {MIN_DRIFT_CHANNELS}")
    logging.info(f"\tUSE_PREPROCESSING_MOTION: {USE_PREPROCESSING_MOTION}")
    logging.info(f"\tN_JOBS: {N_JOBS}")

    # only validate if set: dartsort's own default is valid
    subsampling_presence = sorter_params.get("subsampling_presence")
    assert subsampling_presence is None or 0 < subsampling_presence < 1, (
        f"Subsampling presence must be between 0 and 1 (excluded): {subsampling_presence} is invalid"
    )

    sorting_params = None

    si.set_global_job_kwargs(**job_kwargs)
    t_sorting_start_all = time.perf_counter()

    preprocessed_folder = data_folder

    spikesorted_raw_output_folder = (scratch_folder / "spikesorted_raw").resolve()

    preprocessed_folders = [p for p in map(Path, cli_args.preprocessed) if p.is_dir() and "preprocessed_" in p.name]
    for recording_folder in preprocessed_folders:
        datetime_start_sorting = datetime.now()
        t_sorting_start = time.perf_counter()
        spikesorting_notes = ""

        recording_name = ("_").join(recording_folder.name.split("_")[1:])
        binary_json_file = preprocessed_folder / f"binary_{recording_name}.json"
        binary_pickle_file = preprocessed_folder / f"binary_{recording_name}.pkl"
        sorting_output_folder = results_folder / f"spikesorted_{recording_name}"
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

        # concatenate segments if needed (required by some sorters)
        split_segments = False
        if recording.get_num_segments() > 1:
            logging.info("Concatenating multi-segment recording")
            recording = si.concatenate_recordings([recording])
            split_segments = True

        si_motion = None
        if MOTION_CORRECTION_SUPPORTED:
            if recording.get_num_channels() < MIN_DRIFT_CHANNELS:
                logging.info("Drift correction not enabled due to low number of channels")
                sorter_params[MOTION_CORRECTION_PARAM_NAME] = False

            if SKIP_MOTION_CORRECTION:
                logging.info("Drift correction disabled")
                sorter_params[MOTION_CORRECTION_PARAM_NAME] = False

            # dartsort uses si_motion even if do_motion_estimation is False, so only load it when drift correction is on
            use_motion = recording.get_num_channels() >= MIN_DRIFT_CHANNELS and not SKIP_MOTION_CORRECTION
            if use_motion and USE_PREPROCESSING_MOTION:
                motion_folder = preprocessed_folder / f"motion_{recording_name}"
                if motion_folder.is_dir():
                    motion_info = spre.load_motion_info(motion_folder)
                    si_motion = motion_info["motion"]
                    if si_motion is not None:
                        logging.info(f"Using SI motion: {si_motion}")

                        # If motion correction was applied, retrieve pre-interpolation recording.
                        # This is done since DartSort makes use of motion without interpolating the traces
                        if not split_segments:
                            if isinstance(recording, InterpolateMotionRecording):
                                logging.info("Undoing motion interpolation!")
                                # We need two parents because the chain is astype(float) -> InterpolateMotionRecording
                                # Interpolation could drop some channels, so we keep track of the original ones
                                # and select the channels so the sorting only uses channels present in the preprocessed recording
                                interpolated_channel_ids = recording.channel_ids
                                recording = recording.get_parent().get_parent()
                                recording = recording.select_channels(interpolated_channel_ids)
                        elif motion_correction_params["apply"]:
                            # For multi-segment, reverting motion interpolation is more complex: recordings get concatenated,
                            # motion-corrected, split into segments again. Handling this properly would require undoing the concatenation.
                            logging.warning(
                                "Cannot automatically undo motion interpolation for multi-segment recordings."
                            )
                            si_motion = None

        # set for every recording (also to None) so motion from a previous recording is never reused
        sorter_params["si_motion"] = si_motion
        sorter_params["n_jobs_small"] = N_JOBS - 2

        # run sorter
        try:
            sorting = ss.run_sorter(
                SORTER_NAME,
                recording,
                folder=spikesorted_raw_output_folder / recording_name,
                verbose=False,
                delete_output_folder=False,
                remove_existing_folder=True,
                **sorter_params,
            )
            logging.info(f"\tRaw sorting output: {sorting}")
            n_original_units = int(len(sorting.unit_ids))
            spikesorting_notes += f"\n- {SORTER_NAME} found {n_original_units} units, "
            # per recording (motion params differ between recordings); keep a short summary of the motion
            # instead of its full arrays in the processing metadata
            sorting_params = sorting.sorting_info["params"]
            sorting_params["sorter_params"]["si_motion"] = str(si_motion) if si_motion is not None else None

            # safe delete the output folder
            try:
                shutil.rmtree(spikesorted_raw_output_folder / recording_name / "sorter_output")
            except Exception as e:
                logging.info(f"\tError deleting sorter output folder: {e}")

            # remove empty units
            sorting = sorting.remove_empty_units()
            # remove spikes beyond num_samples (if any)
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
