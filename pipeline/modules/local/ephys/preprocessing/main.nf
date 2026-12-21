// One job (a recording segment / shank of a sample sheet row, written by EPHYS_JOB_DISPATCH): phase shift, filtering, denoising
// and motion correction (aind-ephys-preprocessing). Every output is named after the job's recording.
process EPHYS_PREPROCESSING {
    tag "${meta.id}"
    label 'process_high'

    input:
    tuple val(meta), path(job),
          path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*')   // the row's metadata files and raw session (empty when read in place by URI)
    val(step_params)    // the step's parameters: the JSON text of its params.json (workflows/aind_ephys.nf stepParams)

    output:
    // the job's preprocessed recording, in one item: the recording (folder + description), the binary description,
    // the motion, the visualization data, the data process and the status: 'skipped' when preprocessing skipped the
    // job (too short, too many bad channels; its preprocessed folder then holds only error.txt), otherwise 'ok'
    tuple val(meta), path('preprocessed_*', arity: '1..*'), path('binary_*', arity: '0..*'), path('motion_*', arity: '0..*'),
          path('preprocessedviz_*', arity: '1..*'), path('data_process_preprocessing_*.json', arity: '0..*'),
          eval('if ls preprocessed_*/error.txt > /dev/null 2>&1; then echo skipped; else echo ok; fi'), emit: recording
    tuple val(meta), path('motioncorrected_*', arity: '0..*'), emit: motioncorrected
    tuple val(meta), path('data_process_preprocessing_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA
    tuple val(meta), path('preprocessing_*', arity: '0..*'), emit: metadata

    script:
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running preprocessing.py..."
    preprocessing.py \\
        --params params.json \\
        --session ecephys_session \\
        --job ${job} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "preprocessed_${meta.id}"
    touch "preprocessed_${meta.id}.json" "binary_${meta.id}.json" "preprocessedviz_${meta.id}.json" "data_process_preprocessing_${meta.id}.json"
    """
}
