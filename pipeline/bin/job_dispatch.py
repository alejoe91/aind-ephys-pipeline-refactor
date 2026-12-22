#!/usr/bin/env python
# job dispatch step of the AIND ephys pipeline (aind-ephys-job-dispatch): one session -> its jobs
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
#
# Finds the session's AP streams (with their LFP stream, if any), slices them to the sample sheet row's interval and
# splits them into one job per recording segment and shank. Each job is written as job_<recording>.json; the workflow
# runs preprocessing and every following step once per job, in parallel.
#
# Where the data is read from:
#   - AIND sessions on S3 (remote_path): the compressed Zarr streams are listed and read in place by s3:// URI; only
#     the session's metadata files are staged (ecephys_session/)
#   - everything else (local AIND sessions, SpikeGLX, Open Ephys, NWB): the session is staged as ecephys_data/<name>,
#     and the job's recording paths are written as ecephys_data/<name>/... (staged_dict), so every task that stages
#     the session at the same place resolves them
import utils
import argparse
import json
import logging
import sys
import warnings
from pathlib import Path

warnings.filterwarnings("ignore")

import numpy as np
import probeinterface as pi
import spikeinterface as si
import spikeinterface.extractors as se
from spikeinterface.core.core_tools import (
    SIJsonEncoder, element_is_path, extractor_dict_iterator, set_value_in_extractor_dict
)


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


cli = argparse.ArgumentParser(description="job dispatch step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--input", dest="input", required=True, choices=["aind", "spikeglx", "openephys", "nwb", "spikeinterface"])
cli.add_argument("--data", dest="data", required=True)                   # the staged session folder (ecephys_data)
cli.add_argument("--remote-path", dest="remote_path", type=value, required=True)   # s3://<bucket>/<session> (AIND read in place) or null
cli.add_argument("--session", dest="session", required=True)             # the staged session metadata files (ecephys_session)
cli.add_argument("--skip-streams", dest="skip_streams", type=value, required=True)  # ';'-separated substrings, or null
cli.add_argument("--start", dest="start", type=value, required=True)     # seconds, or null: from the start
cli.add_argument("--end", dest="end", type=value, required=True)         # seconds, or null: to the end
cli.add_argument("--params", dest="params", required=True)   # this step's parameters (params.json written by the module)
cli.add_argument("--acquisition-name", dest="acquisition_name", default=None)   # the session's acquisition name in log-schema records (passed by the pipeline)
cli_args = cli.parse_args()

data_folder = Path(cli_args.data)
metadata_folder = Path(cli_args.session)
results_folder = Path(".")

DEFAULT_ACCEPTED_NEGATIVE_DEVIATION_MS = 0.2  # we allow for small negative timestamps diff glitches
DEFAULT_MAX_NUM_NEGATIVE_TIMESTAMPS = 10  # maximum number of negative timestamps allowed below the accepted deviation
DEFAULT_ABS_MAX_TIMESTAMPS_DEVIATION_MS = 2  # absolute maximum deviation allowed for timestamps (also positive)
DEFAULT_MAX_PERCENT_ZERO_TIMESTAMPS_DIFF = 0.02  # percent of zero timestamps diff allowes


def list_zarr_paths(bucket, prefix):
    """List the *.zarr folders under s3://bucket/prefix, trying anonymous access first (like si.read_zarr)."""
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config
    from botocore.exceptions import ClientError, NoCredentialsError

    errors = []
    for config in (Config(signature_version=UNSIGNED), None):
        try:
            paginator = boto3.client("s3", config=config).get_paginator("list_objects_v2")
            return sorted(
                f"s3://{bucket}/{cp['Prefix'].rstrip('/')}"
                for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/")
                for cp in page.get("CommonPrefixes", [])
                if cp["Prefix"].rstrip("/").endswith(".zarr")
            )
        except (ClientError, NoCredentialsError) as e:
            errors.append(e)
    raise PermissionError(f"Cannot list s3://{bucket}/{prefix} anonymously or with credentials: {errors}")


def read_settings_probe(ecephys_folder, remote_ecephys, experiment_name, openephys_stream_name):
    """The probe from the Open Ephys settings in ecephys_clipped/ (local folder, or read from S3 when streaming)."""
    experiment_number = int(experiment_name.replace("experiment", ""))
    settings_name = "settings.xml" if experiment_number == 1 else f"settings_{experiment_number}.xml"
    if remote_ecephys is None:
        experiment_folder = list((ecephys_folder / "ecephys_clipped").glob(f"**/{experiment_name}/"))[0]
        settings_file = experiment_folder.parent / settings_name
    else:
        import s3fs

        fs = s3fs.S3FileSystem()
        clipped_folder = f"{remote_ecephys}/ecephys_clipped"
        experiment_folder = utils.retry_transient(
            fs.glob, f"{clipped_folder}/**/{experiment_name}", what="listing ecephys_clipped"
        )[0]
        settings_file = Path(settings_name)
        utils.retry_transient(
            fs.get, f"{experiment_folder.rsplit('/', 1)[0]}/{settings_name}", str(settings_file),
            what=f"downloading {settings_name}"
        )
    return pi.read_openephys(settings_file, stream_name=openephys_stream_name)


def update_legacy_probe_name(recording, ecephys_folder, remote_ecephys, experiment_name, openephys_stream_name):
    """Update the legacy probe name for the given recording."""
    updated_probe = None
    probegroup = recording.get_probegroup()
    if len(probegroup.probes) == 1:
        probe_name = probegroup.probes[0].name
        if probe_name is None or probe_name == "":
            logging.info(
                f"\t\tProbe name is missing for {experiment_name} - {openephys_stream_name}! "
                "Parsing Open Ephys settings to load up-to-date probe info"
            )
            updated_probe = read_settings_probe(ecephys_folder, remote_ecephys, experiment_name, openephys_stream_name)
            recording.set_probe(updated_probe)
    return updated_probe


def check_timestamps(
    recording,
    accepted_negative_deviation_ms=DEFAULT_ACCEPTED_NEGATIVE_DEVIATION_MS,
    max_num_negative_timestamps=DEFAULT_MAX_NUM_NEGATIVE_TIMESTAMPS,
    abs_max_timestamps_deviation_ms=DEFAULT_ABS_MAX_TIMESTAMPS_DEVIATION_MS,
    max_percent_zero_timestamps_diff=DEFAULT_MAX_PERCENT_ZERO_TIMESTAMPS_DIFF,
):
    """Check that timestamps are (almost) monotonically increasing.

    Returns a message describing the problem if timestamps are faulty, None otherwise.
    """
    for segment_index in range(recording.get_num_segments()):
        times = recording.get_times(segment_index=segment_index)
        times_diff_ms = np.diff(times) * 1000
        # Check for negative timestamps
        num_negative_times = np.sum(times_diff_ms < -accepted_negative_deviation_ms)
        if num_negative_times > max_num_negative_timestamps:
            return f"too many negative timestamps diffs below {accepted_negative_deviation_ms}: {num_negative_times}"
        # Check for max timestamp gaps
        max_time_diff_ms = np.max(np.abs(times_diff_ms))
        if max_time_diff_ms > abs_max_timestamps_deviation_ms:
            return f"too large time diff deviation: {max_time_diff_ms} ms"
        # Check for 0 timestamps diff
        num_zero_diffs = np.sum(times_diff_ms == 0)
        if num_zero_diffs >= max_percent_zero_timestamps_diff * len(times_diff_ms):
            return f"too many zero diffs: {num_zero_diffs}/{len(times_diff_ms)}"
    return None


def slice_segments(recording, start, end):
    """The recording cut to [start, end] seconds from the start of each segment (None: from the start / to the end)."""
    sliced = []
    for segment in si.split_recording(recording):
        fs = segment.sampling_frequency
        num_samples = segment.get_num_samples()
        start_frame = 0 if start is None else min(int(start * fs), num_samples)
        end_frame = num_samples if end is None else min(int(end * fs), num_samples)
        sliced.append(segment.frame_slice(start_frame=start_frame, end_frame=end_frame))
    return si.append_recordings(sliced)


def staged_dict(recording, staged):
    """
    The recording's dict with every path into the staged session written as ecephys_data/<name>/..., relative to the
    task directory (relative_paths=True): every task that stages the session at ecephys_data/ resolves it with
    si.load(d, base_folder="."). Unlike to_dict(relative_to=...), symlinks are not followed, so the paths do not depend
    on where the task directory is (e.g. node-local scratch). Other paths (s3:// URIs) are kept.
    """
    d = recording.to_dict(recursive=True)
    for element in [e for e in extractor_dict_iterator(d) if element_is_path(e)]:
        if "://" in str(element.value):
            continue
        path = Path(element.value).resolve()
        for staged_path in staged:
            real = staged_path.resolve()
            if path == real or real in path.parents:
                set_value_in_extractor_dict(d, element.access_path, (staged_path / path.relative_to(real)).as_posix())
                d["relative_paths"] = True
    return d


def is_skipped(stream_name, skip_streams):
    """Whether the stream matches one of the sample sheet's skip_streams substrings."""
    skipped = any(s in stream_name for s in skip_streams)
    if skipped:
        logging.info(f"\t\tSkipping {stream_name} (skip_streams: {skip_streams})")
    return skipped


def the_one(paths, what):
    """The only element of paths (one session per sample sheet row)."""
    if len(paths) == 0:
        raise utils.InputError(f"No valid {what} found.")
    if len(paths) > 1:
        raise utils.InputError(f"Multiple {what} found: {[str(p) for p in paths]}. Please only add one at a time")
    return paths[0]


def run() -> None:
    """Entrypoint for the job dispatch step."""
    with open(cli_args.params, "r") as f:
        full_params = json.load(f)
    utils.setup_logging(full_params.get("logging"), "Job Dispatch", cli_args.acquisition_name)
    job_dispatch_params = full_params["job_dispatch"]
    SPLIT_SEGMENTS = job_dispatch_params["split_segments"]
    SPLIT_GROUPS = job_dispatch_params["split_groups"]
    TIMESTAMPS_STRATEGY = job_dispatch_params["timestamps_strategy"]
    INPUT = cli_args.input
    MIN_RECORDING_DURATION = float(job_dispatch_params["min_recording_duration"])
    REMOTE_PATH = cli_args.remote_path
    STREAMING = REMOTE_PATH is not None
    START, END = cli_args.start, cli_args.end
    SLICED = START is not None or END is not None
    SKIP_STREAMS = [s for s in str(cli_args.skip_streams or "").split(";") if s.strip() != ""]
    if START is not None and END is not None and START >= END:
        raise utils.InputError(f"start ({START} s) must be before end ({END} s)")

    logging.info(f"Running job dispatch with the following parameters:")
    logging.info(f"\tSPLIT SEGMENTS: {SPLIT_SEGMENTS}")
    logging.info(f"\tSPLIT GROUPS: {SPLIT_GROUPS}")
    logging.info(f"\tTIMESTAMPS STRATEGY: {TIMESTAMPS_STRATEGY}")
    logging.info(f"\tINPUT: {INPUT}")
    logging.info(f"\tMIN_RECORDING_DURATION: {MIN_RECORDING_DURATION}")
    logging.info(f"\tSTREAMING: {STREAMING}")
    logging.info(f"\tINTERVAL: {START} - {END} s")
    logging.info(f"\tSKIP STREAMS: {SKIP_STREAMS}")

    # the staged session (one entry: the session folder or NWB file); none when an AIND session is read in place
    staged = sorted(data_folder.iterdir()) if data_folder.is_dir() else []
    # the session's metadata files (data_description.json, ...), read by the NWB step
    input_folder = str(metadata_folder) if metadata_folder.is_dir() and any(metadata_folder.iterdir()) else None

    logging.info(f"Parsing {INPUT} input folder")
    recording_dict = {}
    if INPUT == "aind":
        session_name = None
        for folder in (metadata_folder, *staged):
            if (folder / "data_description.json").is_file():
                with open(folder / "data_description.json", "r") as f:
                    session_name = json.load(f)["name"]
                break
        remote_ecephys = None
        ecephys_folder = None
        if STREAMING:
            logging.info("Streaming mode enabled.")
            # REMOTE_PATH is s3://{bucket}/{session}; zarrs are in {session}/ecephys/ecephys_compressed/ (new format)
            # or {session}/ecephys_compressed/ (old format, no ecephys/ subfolder)
            bucket, session_prefix = REMOTE_PATH.replace("s3://", "").strip("/").split("/", 1)
            for ecephys_prefix in (f"{session_prefix}/ecephys", session_prefix):
                zarr_paths = utils.retry_transient(
                    list_zarr_paths, bucket, f"{ecephys_prefix}/ecephys_compressed/", what="listing ecephys_compressed"
                )
                if len(zarr_paths) > 0:
                    remote_ecephys = f"s3://{bucket}/{ecephys_prefix}"
                    break
            if session_name is None:
                session_name = session_prefix.split("/")[-1]
        else:
            ecephys_session_folder = the_one(staged, "ecephys sessions")
            if session_name is None:
                session_name = ecephys_session_folder.name
            ecephys_folder = ecephys_session_folder / "ecephys"
            if not (ecephys_folder / "ecephys_clipped").is_dir():
                ecephys_folder = ecephys_session_folder  # old format, no ecephys/ subfolder
            if not (ecephys_folder / "ecephys_clipped").is_dir():
                raise utils.InputError(f"Clipped folder not found in {ecephys_folder}")
            ecephys_compressed_folder = ecephys_folder / "ecephys_compressed"
            zarr_paths = sorted(
                [p for p in ecephys_compressed_folder.iterdir() if p.is_dir() and p.name.endswith(".zarr")]
            )

        logging.info(f"\tSession name: {session_name}")
        if len(zarr_paths) == 0:
            raise utils.InputError(f"No zarr folders found for session {session_name}")
        logging.info(f"\tNum. zarr folders {len(zarr_paths)}")
        for zarr_path in zarr_paths:
            full_stream_name = Path(str(zarr_path)).name.replace(".zarr", "")
            # stream_name is organized as: {experiment_name}_{openephys_stream_name}.zarr
            experiment_name = full_stream_name.split("_")[0]
            openephys_stream_name = "_".join(full_stream_name.split("_")[1:])
            is_ap_stream = (
                "NI-DAQ" not in openephys_stream_name
                and "LFP" not in openephys_stream_name
                and "Rhythm" not in openephys_stream_name
            )
            if not is_ap_stream or is_skipped(full_stream_name, SKIP_STREAMS):
                continue
            recording_name = f"{full_stream_name}_recording"
            recording = utils.retry_transient(si.read_zarr, str(zarr_path), what=f"opening {full_stream_name}")

            if not recording.has_probe():
                logging.info(f"\t\tSkipping {full_stream_name} - no probe information available!")
                continue

            # Fix legacy assets with missing probe information in case of missing names
            updated_probe = update_legacy_probe_name(
                recording, ecephys_folder, remote_ecephys, experiment_name, openephys_stream_name
            )

            recording_dict[(session_name, recording_name)] = {}
            recording_dict[(session_name, recording_name)]["raw"] = recording

            # load the associated LF stream (if available)
            if "AP" in openephys_stream_name:
                parent, name = str(zarr_path).rsplit("/", 1)
                lf_stream_path = f"{parent}/{name.replace('AP', 'LFP')}"
                try:
                    recording_lf = utils.retry_transient(si.read_zarr, lf_stream_path)
                    if updated_probe is not None:
                        recording_lf.set_probe(updated_probe)
                    recording_dict[(session_name, recording_name)]["lfp"] = recording_lf
                except Exception as e:
                    utils.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                    logging.info(f"\t\tNo LFP stream found for {openephys_stream_name}")

    elif INPUT == "spikeglx":
        spikeglx_folder = the_one([p for p in staged if p.is_dir()], "SpikeGLX folders")
        session_name = spikeglx_folder.name
        stream_names, stream_ids = se.get_neo_streams("spikeglx", spikeglx_folder)

        # spikeglx has only one block
        block_index = 0

        logging.info(f"\tSession name: {session_name}")
        logging.info(f"\tNum. streams: {len(stream_names)}")
        for stream_name in stream_names:
            if any(x in stream_name for x in ("nidq", "lf", "SYNC", "obx")) or is_skipped(stream_name, SKIP_STREAMS):
                continue
            recording = se.read_spikeglx(spikeglx_folder, stream_name=stream_name)
            recording_name = f"block{block_index}_{stream_name}_recording"
            recording_dict[(session_name, recording_name)] = {}
            recording_dict[(session_name, recording_name)]["raw"] = recording

            # load the associated LF stream (if available)
            if "ap" in stream_name:
                stream_name_lf = stream_name.replace("ap", "lf")
                try:
                    recording_lf = se.read_spikeglx(spikeglx_folder, stream_name=stream_name_lf)
                    recording_dict[(session_name, recording_name)]["lfp"] = recording_lf
                except Exception:
                    logging.info(f"\t\tNo LFP stream found for {stream_name}")

    elif INPUT == "openephys":
        # get blocks/experiments and streams info
        openephys_folder = the_one(
            sorted({p.parent for p in data_folder.rglob("Record Node*") if p.is_dir()}), "Open Ephys folders"
        )
        session_name = openephys_folder.name
        num_blocks = se.get_neo_num_blocks("openephysbinary", openephys_folder)
        stream_names, stream_ids = se.get_neo_streams("openephysbinary", openephys_folder)

        logging.info(f"\tSession name: {session_name}")
        logging.info(f"\tNum. Blocks {num_blocks} - Num. streams: {len(stream_names)}")

        # load first stream to map block_indices to experiment_names
        rec_test = se.read_openephys(openephys_folder, block_index=0, stream_name=stream_names[0])
        record_node = list(rec_test.neo_reader.folder_structure.keys())[0]
        experiments = rec_test.neo_reader.folder_structure[record_node]["experiments"]
        exp_ids = list(experiments.keys())
        experiment_names = [experiments[exp_id]["name"] for exp_id in sorted(exp_ids)]

        for block_index in range(num_blocks):
            for stream_name in stream_names:
                if any(x in stream_name for x in ("NI-DAQ", "LFP", "SYNC", "ADC")):
                    continue
                experiment_name = experiment_names[block_index]
                exp_stream_name = f"{experiment_name}_{stream_name}"
                if is_skipped(exp_stream_name, SKIP_STREAMS):
                    continue
                recording = se.read_openephys(
                    openephys_folder, load_sync_timestamps=True, stream_name=stream_name, block_index=block_index
                )
                if not recording.has_probe():
                    logging.info(f"\t\tSkipping {stream_name} - no probe information available!")
                    continue
                recording_name = f"{exp_stream_name}_recording"
                recording_dict[(session_name, recording_name)] = {}
                recording_dict[(session_name, recording_name)]["raw"] = recording

                # load the associated LFP stream (if available)
                if "AP" in stream_name:
                    stream_name_lf = stream_name.replace("AP", "LFP")
                    try:
                        recording_lf = se.read_openephys(
                            openephys_folder, stream_name=stream_name_lf, block_index=block_index
                        )
                        recording_dict[(session_name, recording_name)]["lfp"] = recording_lf
                    except Exception:
                        logging.info(f"\t\tNo LFP stream found for {stream_name}")

    elif INPUT == "nwb":
        from spikeinterface.extractors.nwbextractors import NwbRecordingExtractor

        # the staged NWB file, or the .nwb file in the staged folder
        nwb_files = [p for p in staged if p.name.endswith(".nwb")]
        if len(nwb_files) == 0 and len(staged) == 1 and staged[0].is_dir():
            nwb_files = [p for p in staged[0].iterdir() if p.name.endswith(".nwb")]
        nwb_file = the_one(nwb_files, "NWB files")
        logging.info(f"Processing NWB file: {nwb_file}")
        session_name = nwb_file.stem

        # NWB has only one block
        num_blocks = 1
        block_index = 0

        electrical_series_paths = NwbRecordingExtractor.fetch_available_electrical_series_paths(nwb_file)

        logging.info(f"\tSession name: {session_name}")
        logging.info(f"\tNum. Blocks {num_blocks} - Num. streams: {len(electrical_series_paths)}")
        for electrical_series_path in electrical_series_paths:
            # only use paths in acquisition
            if "acquisition" not in electrical_series_path:
                continue
            stream_name = electrical_series_path.replace("/", "-")
            if is_skipped(stream_name, SKIP_STREAMS):
                continue
            recording = se.read_nwb_recording(nwb_file, electrical_series_path=electrical_series_path)
            if recording.sampling_frequency < 10000:
                logging.info(
                    f"\t\t{electrical_series_path} is probably an LFP signal (sampling frequency: "
                    f"{recording.sampling_frequency} Hz). Skipping"
                )
                continue
            if not recording.has_channel_location():
                logging.info(
                    f"\t\t{electrical_series_path} does not have probe information. Skipping. "
                    "Make sure to include the probe information in the NWB file."
                )
                continue
            recording_name = f"block{block_index}_{stream_name}_recording"
            recording_dict[(session_name, recording_name)] = {}
            recording_dict[(session_name, recording_name)]["raw"] = recording
            # Since NWB files currently only load locations, we also need to load the probe information from
            # the NWB file to get the probe name and other metadata. This is fixed in 0.105 since the probe is
            # dumped to the dict.
            from pynwb import NWBHDF5IO

            group_names = np.unique(recording.get_channel_groups())
            try:
                with NWBHDF5IO(str(nwb_file), "r", load_namespaces=True) as io:
                    nwbfile = io.read()
                    devices = {nwbfile.electrode_groups[group_name].device for group_name in group_names}
                    assert len(devices) == 1, (
                        f"Found multiple devices associated to {electrical_series_path}: "
                        f"{sorted(d.name for d in devices)}. Expected a single probe/device."
                    )
                    device = devices.pop()
                    device_name = device.name
                    device_manufacturer = device.manufacturer
                    device_description = device.description
                    locations_by_group = {
                        group_name: nwbfile.electrode_groups[group_name].location for group_name in group_names
                    }

                unique_locations = set(locations_by_group.values())
                electrode_group_location = unique_locations.pop() if len(unique_locations) == 1 else None

                locations = recording.get_channel_locations()
                probe = pi.Probe(ndim=2, si_units="um", name=device_name, manufacturer=device_manufacturer)
                probe.set_contacts(
                    positions=locations,
                    shapes="circle",
                    shape_params={"radius": 5},
                    contact_ids=recording.get_channel_ids(),
                )
                probe.set_device_channel_indices(np.arange(recording.get_num_channels()))
                if len(group_names) > 1:
                    probe.set_shank_ids(recording.get_channel_groups())
                if device_description is not None:
                    probe.annotate(description=device_description)
                if electrode_group_location is not None:
                    probe.annotate(electrode_group_location=electrode_group_location)
                recording.set_probe(probe)
            except Exception as e:
                logging.info(
                    f"\t\tCould not retrieve probe/device information from ElectrodeGroups for "
                    f"{electrical_series_path}: {e}"
                )

    elif INPUT == "spikeinterface":
        # a recording saved by SpikeInterface (folder, .json or .pkl), loaded with si.load; when the staged path does
        # not load, its sub-folders are tried, each one a block (as job_dispatch's reader_type "spikeinterface")
        # shortcut: the other spikeinterface_info readers (reader_type + reader_kwargs + probe_paths) are not ported;
        # add a per-row reader JSON if they are needed
        si_path = the_one(staged, "SpikeInterface recordings")
        session_name = si_path.stem
        logging.info(f"\tSession name: {session_name}")
        try:
            candidates = [(si_path, si.load(str(si_path)))]
        except Exception:
            candidates = []
            for sub_path in sorted(p for p in si_path.iterdir() if p.is_dir()) if si_path.is_dir() else []:
                try:
                    candidates.append((sub_path, si.load(str(sub_path))))
                except Exception:
                    logging.info(f"\t\t{sub_path.name} is not a SpikeInterface recording")
        for block_index, (path, recording) in enumerate(candidates):
            logging.info(f"\tLoaded SpikeInterface recording from {path}")
            recording_name = f"block{block_index}_stream0_recording"
            recording_dict[(session_name, recording_name)] = {"raw": recording}

    if len(recording_dict) == 0:
        raise utils.InputError("No recordings found to process after parsing the input folder!")

    def check_times(rec):
        return check_timestamps(rec)

    # with "reset", if any stream of a session has faulty timestamps, all streams of that session
    # are reset, so that the output times are consistent across streams
    sessions_to_reset = {}
    if TIMESTAMPS_STRATEGY == "reset":
        for (session_name, recording_name), rec_dict in recording_dict.items():
            if session_name in sessions_to_reset:
                continue
            bad_times_msg = check_times(rec_dict["raw"])
            if bad_times_msg is not None:
                sessions_to_reset[session_name] = f"{recording_name}: {bad_times_msg}"
                logging.warning(
                    f"\tFaulty timestamps in {session_name}-{recording_name} ({bad_times_msg}): "
                    f"resetting timestamps of all streams of {session_name}"
                )

    # populate job dict list
    job_dict_list = []
    logging.info("Recording to be processed in parallel:")
    for session_recording_name in recording_dict:
        session_name, recording_name = session_recording_name
        recording = recording_dict[session_recording_name]["raw"]
        recording_lfp = recording_dict[session_recording_name].get("lfp", None)

        if MIN_RECORDING_DURATION != -1:
            duration = recording.get_total_duration()
            if duration < MIN_RECORDING_DURATION:
                logging.info(
                    f"\tSkipping recording {session_name}-{recording_name} with duration {np.round(duration, 2)}s"
                )
                continue

        HAS_LFP = recording_lfp is not None
        if not SPLIT_SEGMENTS:
            recordings = [recording]
            recordings_lfp = [recording_lfp] if HAS_LFP else None
        else:
            recordings = si.split_recording(recording)
            recordings_lfp = si.split_recording(recording_lfp) if HAS_LFP else None

        for recording_index, recording in enumerate(recordings):
            if SPLIT_SEGMENTS:
                recording_name_segment = f"{recording_name}{recording_index + 1}"
            else:
                recording_name_segment = f"{recording_name}"

            if HAS_LFP:
                recording_lfp = recordings_lfp[recording_index]

            # timestamps should be monotonically increasing, but we allow for small glitches
            bad_times_msg = None
            if TIMESTAMPS_STRATEGY == "drop":
                bad_times_msg = check_times(recording)
                if bad_times_msg is not None:
                    logging.warning(f"\tDropping recording {session_name}-{recording_name_segment}: {bad_times_msg}")
                    continue
            elif session_name in sessions_to_reset:
                bad_times_msg = sessions_to_reset[session_name]
                recording.reset_times()
                if HAS_LFP:
                    recording_lfp.reset_times()

            # the sample sheet row's interval (replaces debug / debug_duration)
            if SLICED:
                recording = slice_segments(recording, START, END)
                if HAS_LFP:
                    recording_lfp = slice_segments(recording_lfp, START, END)

            duration = np.round(recording.get_total_duration(), 2)

            # If multiple channel groups, process in parallel
            # a group name of None means the recording is not split
            if SPLIT_GROUPS and len(np.unique(recording.get_channel_groups())) > 1:
                groups = recording.split_by("group")
                groups_lfp = {}
                if HAS_LFP:
                    groups_lfp = recording_lfp.split_by("group")
                    # AP and LFP are the same physical channels, so their groups should match.
                    # If they don't, we drop the LFP stream for the groups that are missing.
                    missing_lfp_groups = set(groups) - set(groups_lfp)
                    if missing_lfp_groups:
                        logging.warning(
                            f"\t{recording_name_segment}: AP and LFP channel groups differ - "
                            f"skipping LFP stream for group(s) {sorted(missing_lfp_groups)}"
                        )
            else:
                groups = {None: recording}
                groups_lfp = {None: recording_lfp} if HAS_LFP else {}

            for group_name, recording_group in groups.items():
                if group_name is not None:
                    recording_name_group = f"{recording_name_segment}_group{group_name}"
                else:
                    recording_name_group = recording_name_segment
                job_dict = dict(
                    session_name=session_name,
                    recording_name=str(recording_name_group),
                    recording_dict=staged_dict(recording_group, staged),
                    # shortcut: downstream steps still reset times since SI drops times_kwargs on re-dump,
                    # remove once SI preserves _time_info_modified in si.load
                    skip_times=bad_times_msg is not None,
                    duration=duration,
                    input_folder=input_folder,
                    # a recording sliced to an interval is processed even when shorter than the minimum duration
                    debug=SLICED,
                    sliced=SLICED,
                )
                rec_str = (
                    f"\t{recording_name_group}\n\t\tDuration: {duration} s - "
                    f"Num. channels: {recording_group.get_num_channels()}"
                )
                if group_name in groups_lfp:
                    job_dict["recording_lfp_dict"] = staged_dict(groups_lfp[group_name], staged)
                    rec_str += f" (with LFP stream)"
                logging.info(rec_str)
                if bad_times_msg is not None:
                    logging.info(f"\t\tResetting timestamps: {bad_times_msg}")
                job_dict_list.append(job_dict)

    if len(job_dict_list) == 0:
        raise utils.InputError("No jobs left after the duration and timestamps checks!")

    # one file per job, named after its recording (the workflow keys every step's outputs on it)
    for job_dict in job_dict_list:
        job_dict["multi_input"] = False
        with open(results_folder / f"job_{job_dict['recording_name']}.json", "w") as f:
            json.dump(job_dict, f, indent=4, cls=SIJsonEncoder)
    logging.info(f"Generated {len(job_dict_list)} job config files")


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/utils.py, conf/base.config)
    utils.run(run)
