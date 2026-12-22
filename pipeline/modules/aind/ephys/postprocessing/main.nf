// Remove duplicates, compute extensions and quality metrics (aind-ephys-postprocessing)
process EPHYS_POSTPROCESSING {
    tag "${meta.id}"
    label 'process_high'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    // the row's metadata files and raw session (empty when read in place by URI)
    tuple val(meta), path(job), path(preprocessed), path(binary), path(motion), path(spikesorted), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*')
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('postprocessed_*', arity: '1'), emit: postprocessed
    // gathered by EPHYS_METADATA
    tuple val(meta), path('data_process_postprocessing_*.json', arity: '0..*'), emit: data_process, topic: data_process
    tuple val(meta), path('postprocessing_*', arity: '0..*'), emit: metadata
    tuple val("${task.process}"), val('spikeinterface'), eval("python -c \"from importlib.metadata import version; print(version('spikeinterface'))\""), topic: versions, emit: versions_spikeinterface

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def binary_arg = binary ? "--binary ${binary}" : ''
    def motion_arg = motion ? "--motion ${motion}" : ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running postprocessing.py..."
    postprocessing.py \\
        --params params.json \\
        --session ecephys_session \\
        --job ${job} \\
        --preprocessed ${preprocessed} \\
        ${binary_arg} \\
        ${motion_arg} \\
        --spikesorted ${spikesorted} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "postprocessed_${meta.id}.zarr"
    touch "data_process_postprocessing_${meta.id}.json"
    """
}
