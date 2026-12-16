// Session-level AIND metadata of the results (from aind-ephys-results-collector): processing.json from every step's
// data process, the derived data_description.json, visualization_output.json and the session's other metadata JSONs.
// Only small JSON files are staged; every other result is published per job by the workflow.
process EPHYS_METADATA {
    tag 'metadata'
    label 'process_single'

    input:
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)
    path jobs                                     // every job_<recording>.json (session name)
    path data_process                             // every step's data_process_*.json (the data_process topic)
    path visualization                            // every visualization_<recording>.json

    output:
    path '*.json', emit: metadata

    script:
    def job_arg = jobs ? "--job ${jobs}" : ''
    def data_process_arg = data_process ? "--data-process ${data_process}" : ''
    def visualization_arg = visualization ? "--visualization ${visualization}" : ''
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running aind_metadata.py..."
    aind_metadata.py \\
        --session ecephys_session \\
        ${job_arg} \\
        ${data_process_arg} \\
        ${visualization_arg} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version ${workflow.manifest.version}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch processing.json data_description.json visualization_output.json
    """
}
