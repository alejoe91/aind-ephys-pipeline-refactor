// Add the sorted units to the NWB files (aind-units-nwb), from each job's analyzer (read in place) and curation labels
process NWB_UNITS {
    tag "${meta.id}"
    label 'process_single_memory'

    input:
    // the row's metadata files, raw session and job files, its sorted jobs' analyzer locations (read in place, not
    // staged), every job's unit_labels_<recording>.csv and the row's NWB files
    tuple val(meta), path(session, stageAs: 'ecephys_session/*'), path(data, stageAs: 'ecephys_data/*'), path(jobs), val(postprocessed), path(unit_labels),
          path(nwb, stageAs: 'nwb_ecephys/*')
    val(step_params)    // the step's parameters: the JSON text of its params.json (workflows/aind_ephys.nf stepParams)

    output:
    tuple val(meta), path('*.nwb'), emit: nwb
    tuple val(meta), path('error.txt', arity: '0..*'), emit: error

    script:
    def postprocessed_arg = postprocessed ? "--postprocessed ${[postprocessed].flatten().collect { f -> "'${f}'" }.join(' ')}" : ''
    def unit_labels_arg = unit_labels ? "--unit-labels ${unit_labels}" : ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running nwb_units.py..."
    nwb_units.py \\
        --params params.json \\
        --session ecephys_session \\
        --job ${jobs} \\
        ${postprocessed_arg} \\
        ${unit_labels_arg} \\
        --nwb ${nwb}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch ecephys_session_block0_recording1.nwb
    """
}
