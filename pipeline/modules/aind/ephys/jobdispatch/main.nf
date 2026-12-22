// One session (a sample sheet row): find its AP streams (and their LFP), slice them to the row's interval and split
// them into one job per recording segment and shank (job_<recording>.json; aind-ephys-job-dispatch). The workflow
// preprocesses each job in its own task.
process EPHYS_JOBDISPATCH {
    tag "${meta.id}"
    // the timestamp check reads every stream's timestamps (1.5: 4 CPUs, 32 GB)
    label 'process_low'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    // the row: its input type, the s3:// session read in place (AIND on S3, otherwise null), streams to skip, interval
    // the row's metadata files and raw session (empty when read in place by URI)
    tuple val(meta), val(input_type), val(remote_path), val(skip_streams), val(start), val(end), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*')
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('job_*.json', arity: '1..*'), emit: jobs
    tuple val("${task.process}"), val('spikeinterface'), eval("python -c \"from importlib.metadata import version; print(version('spikeinterface'))\""), topic: versions, emit: versions_spikeinterface

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running job_dispatch.py..."
    job_dispatch.py \\
        --params params.json \\
        --input '${input_type}' \\
        --data ecephys_data \\
        --remote-path '${remote_path}' \\
        --session ecephys_session \\
        --skip-streams '${skip_streams}' \\
        --start '${start}' \\
        --end '${end}' \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    # two streams of two shanks, so the per-shank fan-out and the per-stream LFP are exercised
    for stream in ProbeA ProbeB; do
        touch job_${meta.id}-\${stream}_recording1_group0.json job_${meta.id}-\${stream}_recording1_group1.json
    done
    """
}
