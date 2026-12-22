// Session-level AIND metadata of the results (from aind-ephys-results-collector): processing.json from every step's
// data process, the derived data_description.json, visualization_output.json and the session's other metadata JSONs.
// Only small JSON files are staged; every other result is published per job by the workflow.
process EPHYS_METADATA {
    tag "${meta.id}"
    label 'process_single'

    conda "${moduleDir}/environment.yml"
    container "ghcr.io/allenneuraldynamics/aind-ephys-pipeline-base:1.5.3"

    input:
    // the row's metadata files, every job_<recording>.json (session name), every step's data_process_*.json (the
    // data_process topic) and every visualization_<recording>.json
    tuple val(meta), path(session, stageAs: 'ecephys_session/*'), path(jobs), path(data_process), path(visualization)
    // the step's parameters: the JSON text of its params.json
    val(step_params)

    output:
    tuple val(meta), path('*.json'), emit: metadata
    tuple val("${task.process}"), val('aind-data-schema'), eval("python -c \"from importlib.metadata import version; print(version('aind-data-schema'))\""), topic: versions, emit: versions_aind_data_schema

    when:
    task.ext.when == null || task.ext.when

    script:
    def args = task.ext.args ?: ''
    def job_arg = jobs ? "--job ${jobs}" : ''
    def data_process_arg = data_process ? "--data-process ${data_process}" : ''
    def visualization_arg = visualization ? "--visualization ${visualization}" : ''
    """
    #!/usr/bin/env bash
    set -e
    export OMP_NUM_THREADS=${task.cpus} MKL_NUM_THREADS=${task.cpus} OPENBLAS_NUM_THREADS=${task.cpus} NUMBA_NUM_THREADS=${task.cpus}

    cat > params.json <<'PARAMS_EOF'
${step_params}
PARAMS_EOF

    echo "[${task.tag}] running aind_metadata.py..."
    aind_metadata.py \\
        --params params.json \\
        --session ecephys_session \\
        ${job_arg} \\
        ${data_process_arg} \\
        ${visualization_arg} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        ${args}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch processing.json data_description.json visualization_output.json
    """
}
