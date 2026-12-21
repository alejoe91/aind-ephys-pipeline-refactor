#!/usr/bin/env nextflow
/*
 * AIND Ephys Pipeline
 * https://github.com/AllenNeuralDynamics/aind-ephys-pipeline-refactor
 *
 * Usage:
 *   nextflow run main.nf -profile docker --input samplesheet.csv [--sorter kilosort4]
 *   nextflow run main.nf -profile apptainer --input samplesheet.csv
 *   nextflow run main.nf -profile docker --input_url s3://bucket/session [--job_dispatch.input aind]   (one session)
 *
 * Every parameter and its default is in assets/default_params.json (described in nextflow_schema.json); override with
 * dotted parameters (--preprocessing.filter_type bandpass) or a nested -params-file.
 * Results go to outputDir (RESULTS_PATH, or -output-dir <dir>).
 */

include { validateParameters; samplesheetToList                             } from 'plugin/nf-schema'
include { nestParams; typeParams; warnUnknownKeys; keyOrder; orderParams; singleSession } from './subworkflows/local/utils_nfcore_aind_ephys_pipeline'
include { AIND_EPHYS                                                        } from './workflows/aind_ephys'

workflow {
    main:
    // dotted command-line values (and the Code Ocean App Panel's) arrive as text: convert them to the schema's types,
    // then check every parameter against nextflow_schema.json (types, allowed values, unknown parameters)
    def schema = new groovy.json.JsonSlurper().parse( file("${projectDir}/nextflow_schema.json") )
    def defaults = new groovy.json.JsonSlurper().parse( file("${projectDir}/assets/default_params.json") )
    nestParams( params )
    typeParams( params, schema, schema )
    validateParameters()
    warnUnknownKeys( params, schema, schema )
    orderParams( params, keyOrder( defaults ) )
    // the sessions, [ meta [id], input, path, skip_streams, start, end ] each: the sample sheet's rows (several per run),
    // or without one the session at input_url / DATA_PATH (Code Ocean: the data asset mounted as `input`)
    def sessions = params.input ? samplesheetToList(params.input, "${projectDir}/assets/schema_input.json") : singleSession( params )
    AIND_EPHYS ( sessions )

    publish:
    preprocessed       = AIND_EPHYS.out.preprocessed
    motion             = AIND_EPHYS.out.motion
    spikesorted        = AIND_EPHYS.out.spikesorted
    spikesorted_motion = AIND_EPHYS.out.spikesorted_motion
    postprocessed      = AIND_EPHYS.out.postprocessed
    curated            = AIND_EPHYS.out.curated
    results            = AIND_EPHYS.out.results
    nwb                = AIND_EPHYS.out.nwb
}

// Published outputs, relative to outputDir: each job's files as soon as its task finishes, renamed from the task's file
// names (<prefix><recording>) to the results layout. meta.out is '' with one sample sheet row, '<row id>/' with several
output {
    preprocessed {          // preprocessed/<recording>.json: the preprocessed recording (lazy, refers to the raw data)
        path { meta, file -> file >> "${meta.out}preprocessed/${meta.id}.${file.extension}" }
    }
    motion {                // preprocessed/motion/<recording>
        path { meta, folder -> folder >> "${meta.out}preprocessed/motion/${meta.id}" }
    }
    spikesorted {           // spikesorted/<recording> (successful sorts)
        path { meta, folder -> folder >> "${meta.out}spikesorted/${meta.id}" }
    }
    spikesorted_motion {    // spikesorted/motion/<recording> (sorters with their own motion correction)
        path { meta, folder -> folder >> "${meta.out}spikesorted/motion/${meta.id}" }
    }
    postprocessed {         // postprocessed/<recording>.zarr: the sorting analyzer, with the unit labels (sorted jobs only)
        path { meta, analyzer -> analyzer >> "${meta.out}postprocessed/${meta.id}.zarr" }
        // A failed copy of an analyzer (thousands of objects) does not stop the run. Retrying it would first delete the
        // half-copied folder, and Code Ocean's results bucket does not allow deletes, so the retry could only fail and
        // abort every running task. The analyzer in the work directory, which the later steps read, is unaffected; the
        // failure is logged ("Failed to publish file") and the published copy is incomplete.
        ignoreErrors true
    }
    curated {               // curated/<recording>: the curated sorting (unit labels as properties) and curation.json
        path { meta, folder -> folder >> "${meta.out}curated/${meta.id}" }
    }
    results {               // provenance.json, processing.json, data_description.json, visualization_output.json,
                            // the session metadata files, quality_control.json and quality_control/, at the top level.
                            // Each to its own name, not `path '.'`: a static path is resolved without normalizing, so
                            // on S3 '.' stayed in the keys (results/./provenance.json, shown as a folder named ".")
        path { meta, file -> file >> "${meta.out}${file.name}" }
    }
    nwb {                   // nwb/<session NWB files>
        path { meta, file -> file >> "${meta.out}nwb/${file.name}" }
    }
}
