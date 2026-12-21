# Exit codes of the AIND ephys pipeline (from spirpinias/zarrlazyread, bin/exit_codes.py)
# MIT License, Copyright (c) The spirpinias/zarrlazyread team
"""Exit codes of the scripts in bin/, aligned with the retry policy in conf/base.config, and the in-script retry of
transient S3 / network errors.

A script's failure is turned into the exit code that tells Nextflow what to do:

    137  out of memory (Python MemoryError)    Nextflow retries the task with more memory and time
                                               (the same code as a container killed for exceeding its memory)
     75  transient: S3 / network (EX_TEMPFAIL)  retried by Nextflow: the S3 openings are already retried in the
                                               script (retry_transient), but the data is read lazily throughout a
                                               step, so an S3 error can also come later, mid-computation
     65  bad input (EX_DATAERR)                not retried: the input itself is wrong
      1  anything else (a bug)                 not retried

The traceback and a one-line summary are printed to stderr (the task's .command.err) either way. A process killed by
the kernel for exceeding its container's memory cannot run any of this: it exits 137 on its own, or, when nothing
records an exit code (the whole AWS Batch container is killed), Nextflow sets Integer.MAX_VALUE, which
conf/base.config also retries.

Usage, at the end of a script:  exit_codes.run(main)
In a handler that carries on after a failure (skips a recording, writes an empty result): exit_codes.raise_if_retryable(e)
first, so an out-of-memory or S3 error fails the task (and Nextflow retries it) instead of producing a partial result.
"""
import random
import sys
import time
import traceback

OUT_OF_MEMORY = 137
TRANSIENT = 75
BAD_INPUT = 65
OTHER = 1

_LABEL = {OUT_OF_MEMORY: "out of memory", TRANSIENT: "transient error", BAD_INPUT: "bad input", OTHER: "error"}

# exception class names (in any of an exception's base classes) of transient S3 / network failures, from the Python
# standard library, botocore (AWS SDK) and aiohttp (used by s3fs); matched by name so no SDK has to be importable
_TRANSIENT_TYPES = {
    "ConnectionError", "TimeoutError", "IncompleteRead",
    "EndpointConnectionError", "ConnectTimeoutError", "ReadTimeoutError", "ConnectionClosedError",
    "ResponseStreamingError", "ProtocolError", "NoCredentialsError",
    "ClientConnectionError", "ClientConnectorError", "ServerDisconnectedError", "ServerTimeoutError",
    "ClientPayloadError", "ClientOSError",
}
# error codes / messages of transient S3 responses (throttling, server errors)
_TRANSIENT_TEXT = ("SlowDown", "Throttl", "RequestTimeout", "InternalError", "ServiceUnavailable",
                   "503", "500 ", "Connection reset", "Cannot open")
# ... except a store with nothing at its path ("Cannot open <path>: nothing found at path ''"): not a Zarr store at
# all (e.g. the placeholder analyzer of a skipped job), the same on every attempt
_NOT_TRANSIENT_TEXT = ("nothing found at path",)


class InputError(ValueError):
    """The input itself is wrong (e.g. not an action potential stream, a stream that does not exist): retrying cannot
    help."""


def _chain(exc):
    """The exception and everything it was raised from or while handling."""
    seen = []
    while exc is not None and exc not in seen:
        seen.append(exc)
        exc = exc.__cause__ or exc.__context__
    return seen


def exit_code(exc):
    """The exit code for an exception, from its whole chain."""
    chain = _chain(exc)
    if any(isinstance(e, MemoryError) for e in chain):
        return OUT_OF_MEMORY
    if any(isinstance(e, InputError) for e in chain):
        return BAD_INPUT
    names = {cls.__name__ for e in chain for cls in type(e).__mro__}
    text = " ".join(str(e) for e in chain)
    if names & _TRANSIENT_TYPES or (
        any(t in text for t in _TRANSIENT_TEXT) and not any(t in text for t in _NOT_TRANSIENT_TEXT)
    ):
        return TRANSIENT
    return OTHER


def retry_transient(func, *args, what="S3 access", attempts=5, delay_s=2.0, **kwargs):
    """func(*args, **kwargs), retried in place on transient S3 / network errors (exit code 75): up to `attempts`
    tries, waiting delay_s, 2 x delay_s, 4 x delay_s, ... (plus up to 1 s of jitter) in between. Any other error is
    raised at once; after the last attempt the transient error is raised, and run() exits with 75."""
    for attempt in range(1, attempts + 1):
        try:
            return func(*args, **kwargs)
        except Exception as exc:
            if exit_code(exc) != TRANSIENT or attempt == attempts:
                raise
            wait = delay_s * 2 ** (attempt - 1) + random.uniform(0, 1)
            print(
                f"WARNING: transient error in {what} (attempt {attempt}/{attempts}): {type(exc).__name__}: {exc}; "
                f"retrying in {wait:.0f} s",
                file=sys.stderr,
            )
            time.sleep(wait)


def raise_if_retryable(exc, transient=True):
    """Re-raise exc if a retry can fix it (out of memory, transient S3 / network error); for handlers that otherwise
    carry on after a failure, so such failures reach Nextflow's retries instead of becoming partial results.
    transient=False: only out of memory, for optional network features (e.g. Figpack uploads) whose outage must not
    fail the task."""
    retryable = (OUT_OF_MEMORY, TRANSIENT) if transient else (OUT_OF_MEMORY,)
    if exit_code(exc) in retryable:
        raise exc


def _container_cpu_seconds():
    """CPU time used so far by every process of this container (cgroup v2, else v1), in seconds; None if neither is
    readable (e.g. not in a container). Unlike Nextflow's %cpu, it includes the worker processes that SpikeInterface
    starts with mp_context 'forkserver', which are never reaped back up to the task's main process."""
    try:
        with open("/sys/fs/cgroup/cpu.stat") as f:
            for line in f:
                key, value = line.split()
                if key == "usage_usec":
                    return int(value) / 1e6
    except (OSError, ValueError):
        pass
    for path in ("/sys/fs/cgroup/cpuacct/cpuacct.usage", "/sys/fs/cgroup/cpu,cpuacct/cpuacct.usage"):
        try:
            with open(path) as f:
                return int(f.read()) / 1e9
        except (OSError, ValueError):
            pass
    return None


def _task_cpus():
    """The task's CPUs, as passed with --n-jobs (Nextflow task.cpus); None for the scripts that do not take it."""
    for i, arg in enumerate(sys.argv):
        try:
            if arg == "--n-jobs":
                return int(sys.argv[i + 1])
            if arg.startswith("--n-jobs="):
                return int(arg.split("=", 1)[1])
        except (IndexError, ValueError):
            return None
    return None


def _log_cpu_use(cpu_start, t_start):
    """Log the CPU the script used: core-seconds, the average number of busy cores, and that against the task's
    CPUs, e.g. 'TIME cpu: 21400 core-s over 2726 s = 7.9 cores on average of 16 requested (49%)'."""
    cpu_end = _container_cpu_seconds()
    if cpu_start is None or cpu_end is None:
        return
    wall = time.perf_counter() - t_start
    used = cpu_end - cpu_start
    cores = used / wall if wall > 0 else 0.0
    cpus = _task_cpus()
    of = f" of {cpus} requested ({100 * cores / cpus:.0f}%)" if cpus else ""
    print(f"TIME cpu: {used:.0f} core-s over {wall:.0f} s = {cores:.1f} cores on average{of}", flush=True)


def run(main):
    """Run a script's main(); on failure, print the traceback and exit with the code for the failure. Either way,
    log the CPU the script used (all of its processes; see _container_cpu_seconds)."""
    cpu_start, t_start = _container_cpu_seconds(), time.perf_counter()
    try:
        main()
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException as exc:
        code = exit_code(exc)
        traceback.print_exc()
        print(f"ERROR ({_LABEL[code]}, exit code {code}): {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(code)
    finally:
        try:
            _log_cpu_use(cpu_start, t_start)
        except Exception:
            pass   # measuring must never change a task's outcome
