// Add the sorted units to the NWB files (aind-units-nwb), from each job's analyzer (read in place) and curation labels
process NWB_UNITS {
    tag 'nwb-units'
    label 'process_low'

    input:
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)
    path data, stageAs: 'ecephys_data/*'         // the raw session (staged; empty when its streams are read in place by URI)
    path jobs
    val postprocessed                             // every job's analyzer location (read in place, not staged)
    path unit_labels                              // every job's unit_labels_<recording>.csv
    path nwb, stageAs: 'nwb_ecephys/*'

    output:
    path '*.nwb', emit: nwb
    path 'error.txt', arity: '0..*', emit: error

    script:
    def postprocessed_arg = postprocessed ? "--postprocessed ${[postprocessed].flatten().collect { f -> "'${f}'" }.join(' ')}" : ''
    def unit_labels_arg = unit_labels ? "--unit-labels ${unit_labels}" : ''
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running nwb_units.py..."
    nwb_units.py \\
        --session ecephys_session \\
        --job ${jobs} \\
        ${postprocessed_arg} \\
        ${unit_labels_arg} \\
        --sorter '${params.sorter}' \\
        --nwb ${nwb} \\
        --stub '${params.nwb_units_stub}' \\
        --stub_units '${params.nwb_units_stub_units}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch ecephys_session_block0_recording1.nwb
    """
}
