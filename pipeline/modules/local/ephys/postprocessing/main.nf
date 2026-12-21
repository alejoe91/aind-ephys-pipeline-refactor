// Remove duplicates, compute extensions and quality metrics (aind-ephys-postprocessing)
process EPHYS_POSTPROCESSING {
    tag "${meta.id}"
    label 'process_high'

    input:
    tuple val(meta), path(job), path(preprocessed), path(binary), path(motion), path(spikesorted),
          path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*')   // the row's metadata files and raw session (empty when read in place by URI)
    val(step_params)    // the step's parameters: the JSON text of its params.json (workflows/aind_ephys.nf stepParams)

    output:
    tuple val(meta), path('postprocessed_*', arity: '1'), emit: postprocessed
    tuple val(meta), path('data_process_postprocessing_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA
    tuple val(meta), path('postprocessing_*', arity: '0..*'), emit: metadata

    script:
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
        --pipeline-version '${workflow.manifest.version}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "postprocessed_${meta.id}.zarr"
    touch "data_process_postprocessing_${meta.id}.json"
    """
}
