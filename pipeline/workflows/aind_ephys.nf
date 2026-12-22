//
// AIND ephys pipeline, per sample sheet row (session): job dispatch (the session's streams, split per segment and
// shank) -> per shank, in parallel: preprocessing -> spike sorting -> postprocessing -> curation -> visualization -> QC,
// each job's results published as they are ready; per stream: the LFP; then the session-level AIND metadata, QC
// collection, NWB export
//
// Data movement: an AIND session on S3 is read in place by URI (only its metadata files are staged); any other session
// (local AIND, SpikeGLX, Open Ephys, NWB, SpikeInterface) is staged into the tasks that read raw data, as
// ecephys_data/<name>. Analyzers and LFP Zarrs are read in place by URI; small files (JSON, CSV) are staged; results are
// published by the workflow outputs (main.nf) as each task finishes
//
// Results layout: with one row, the session's results at the top of outputDir; with several, each under <row id>/
// (meta.out, the prefix of every published path)
//
include { EPHYS_JOBDISPATCH      } from '../modules/aind/ephys/jobdispatch/main'
include { EPHYS_PREPROCESSING    } from '../modules/aind/ephys/preprocessing/main'
include { EPHYS_POSTPROCESSING   } from '../modules/aind/ephys/postprocessing/main'
include { EPHYS_CURATION         } from '../modules/aind/ephys/curation/main'
include { EPHYS_VISUALIZATION    } from '../modules/aind/ephys/visualization/main'
include { EPHYS_METADATA         } from '../modules/aind/ephys/metadata/main'
include { EPHYS_QUALITYCONTROL   } from '../modules/aind/ephys/qualitycontrol/main'
include { EPHYS_QCCOLLECTOR      } from '../modules/aind/ephys/qccollector/main'
include { EPHYS_PROVENANCE       } from '../modules/local/ephys/provenance'
include { NWB_LFP                } from '../modules/aind/nwb/lfp/main'
include { NWB_ECEPHYS            } from '../modules/aind/nwb/ecephys/main'
include { NWB_UNITS              } from '../modules/aind/nwb/units/main'
include { SPIKESORT              } from '../subworkflows/aind/spikesort/main'
include { stepParams             } from '../subworkflows/local/utils_nfcore_aind_ephys_pipeline'

workflow AIND_EPHYS {

    take:
    samplesheet     // list: [ meta [id], input, path, skip_streams, start, end ], one per sample sheet row (session)

    main:
    // results: outputDir (nextflow.config); when nothing sets it, it is a folder named "null"
    if( workflow.outputDir.name == 'null' ) {
        error "No results directory: set RESULTS_PATH or pass -output-dir <dir>"
    }
    println "OUTPUT DIR: ${workflow.outputDir}"
    def sorter = params.spikesorting.sorter
    println "SORTER: ${sorter}"

    // Each row: [ meta [id, out, acquisition], input type, the s3:// session read in place (AIND on S3, otherwise
    // null), streams to skip, start, end, its metadata files, its raw session (none when read in place) ]
    def multi = samplesheet.size() > 1
    def rows = samplesheet.collect { row, input_type, input_path, skip_streams_field, start_field, end_field ->
        def session = input_path.toString().replaceAll('/+$', '')
        // an empty optional field comes as [] (nf-schema)
        def skip_streams = skip_streams_field ?: null
        def start = start_field == [] ? null : start_field
        def end = end_field == [] ? null : end_field
        if( start != null && end != null && start >= end ) {
            error "start must be before end: ${row.id}"
        }
        // an AIND session on S3 is read in place (its streams by s3:// URI); every other session is staged
        def streaming = input_type == 'aind' && session.startsWith('s3://')
        println "SESSION ${row.id}: ${session} (${input_type}${streaming ? ', read in place' : ''})"
        // Only the session's metadata files are staged (data_description.json, subject.json, ...): required for AIND,
        // optional (any *.json next to the data) for SpikeGLX, Open Ephys and NWB; none for a SpikeInterface recording,
        // whose own JSON files are not session metadata
        def metadata_folder = session.endsWith('.nwb') ? session.replaceFirst(~'/[^/]+$', '') : session
        def metadata = input_type == 'spikeinterface' || metadata_folder.startsWith('http') ? [] : files("${metadata_folder}/*.json")
        if( input_type == 'aind' && !metadata ) {
            error "No metadata files (*.json) in the AIND session ${session} (row ${row.id})"
        }
        def data = streaming ? [] : file(session, checkIfExists: true)
        // the acquisition name of the steps' log-schema records: the session's data_description.json name (as in
        // 1.5.3), else the row id
        def data_description = metadata.find { f -> f.name == 'data_description.json' }
        def acquisition = data_description ? new groovy.json.JsonSlurper().parseText( data_description.text ).name : null
        def meta = row + [ out: multi ? "${row.id}/".toString() : '', acquisition: acquisition ?: row.id ]
        [ meta, input_type, streaming ? session : null, skip_streams, start, end, metadata, data ]
    }
    // by row id: the row's meta, and its metadata files and raw session (staged into every task that reads them)
    def rowMeta  = rows.collectEntries { r -> [ (r[0].id): r[0] ] }
    def rowFiles = rows.collectEntries { r -> [ (r[0].id): [ r[6], r[7] ] ] }
    def ch_rows  = channel.fromList( rows )

    // Provenance (per row): pipeline version and commit, command line and the parameters of the run
    def provenance = [
        pipeline_url: workflow.manifest.homePage,
        pipeline_version: workflow.manifest.version,
        pipeline_commit: workflow.commitId,
        pipeline_revision: workflow.revision,
        container_tag: workflow.manifest.version,
        sorter: sorter,
        command_line: workflow.commandLine,
        parameters: params
    ]
    EPHYS_PROVENANCE (
        ch_rows.map { r -> [ r[0], groovy.json.JsonOutput.toJson( provenance + [ session: r[0].id ] ) ] }
    )

    // Job dispatch (one task per row): its streams, split per recording segment and shank (job_<recording>.json)
    EPHYS_JOBDISPATCH ( ch_rows, stepParams( [ 'job_dispatch' ] ) )
    // one item per job, so every following step runs per shank. meta: id (the recording, which names every output),
    // row (the sample sheet row's id), out (its results prefix), acquisition (its log-schema acquisition name),
    // stream, segment and shank (null when not split), row_jobs and stream_jobs (the row's and the stream's number of
    // jobs) and row_streams (the row's number of streams)
    def ch_jobs = EPHYS_JOBDISPATCH.out.jobs.flatMap { meta, jobs ->
        def row_jobs = [jobs].flatten()
        def metas = row_jobs.collect { job -> jobMeta( meta, job, row_jobs.size() ) }
        def stream_jobs = metas.countBy { m -> m.stream }
        [ metas, row_jobs ].transpose().collect { m, job ->
            [ m + [ stream_jobs: stream_jobs[m.stream], row_streams: stream_jobs.size() ], job ]
        }
    }
    // every job file of a row, for the steps that run once per row (metadata, NWB)
    def ch_row_jobs = EPHYS_JOBDISPATCH.out.jobs

    // Preprocessing (one task per job): its outputs are the job's own, keyed by the job's meta
    EPHYS_PREPROCESSING ( ch_jobs.map { meta, job -> [ meta, job ] + rowFiles[meta.row] }, stepParams( [ 'preprocessing' ] ) )

    // Each job's lane: one item per job, extended by each step's outputs (one join per step). A step's status
    // ('ok' / 'skipped') goes into meta.status, which the workflow decides by (e.g. what to publish); a skipped job
    // still goes through every step, whose scripts write placeholder outputs for it.
    //   [ meta, job, preprocessed, binary, motion, preprocessedviz, preprocessing data process ]
    def ch_preprocessed = ch_jobs
        .join( EPHYS_PREPROCESSING.out.recording, failOnMismatch: true, failOnDuplicate: true )
        .map { meta, job, preprocessed, binary, motion, viz, pre_dp, status ->
            [ meta + [ status: status ], job, preprocessed, binary, motion, viz, pre_dp ]
        }

    // Spike sorting with the selected sorter (one task per job)
    // the sorter's own section only (with the preprocessing's, for its motion settings)
    SPIKESORT (
        sorter,
        ch_preprocessed.map { meta, _job, preprocessed, binary, motion, _viz, _pre_dp -> [ meta, preprocessed, binary, motion ] },
        stepParams( [ 'preprocessing' ], [ spikesorting: [ sorter: sorter, (sorter): params.spikesorting[sorter] ] ] )
    )
    //   ... + [ spikesorted, spikesorted motion, sorting data process ]; meta.status: the sorting's
    def ch_sorted = ch_preprocessed
        .join( SPIKESORT.out.sorted, failOnMismatch: true, failOnDuplicate: true )
        .map { meta, job, preprocessed, binary, motion, viz, pre_dp, spikesorted, sorted_motion, sort_dp, status ->
            [ meta + [ status: status ], job, preprocessed, binary, motion, viz, pre_dp, spikesorted, sorted_motion, sort_dp ]
        }

    // Postprocessing (one task per job)
    EPHYS_POSTPROCESSING (
        ch_sorted.map { meta, job, preprocessed, binary, motion, _viz, _pre_dp, spikesorted, _sorted_motion, _sort_dp ->
            [ meta, job, preprocessed, binary, motion, spikesorted ] + rowFiles[meta.row]
        },
        stepParams( [ 'postprocessing', 'preprocessing' ] )
    )

    // Each job's analyzer, passed on by its location (S3 URI on AWS Batch): the following steps read only the arrays
    // they use instead of staging the whole analyzer
    def ch_analyzer = EPHYS_POSTPROCESSING.out.postprocessed.map { meta, analyzer -> [ meta, analyzer.toUriString() ] }

    // Curation (one task per job): unit labels (written into the analyzer too) and the curated sorting
    EPHYS_CURATION ( ch_analyzer, stepParams( [ 'curation' ] ) )
    // the analyzers of the sorted jobs, with their unit labels (placeholders of skipped jobs left out)
    def ch_labelled = EPHYS_CURATION.out.analyzer.filter { meta, _analyzer -> meta.status == 'ok' }
    //   ... + [ analyzer location, unit labels, curation, curated sorting ]
    def ch_curated = ch_sorted
        .join( ch_analyzer, failOnMismatch: true, failOnDuplicate: true )
        .join( EPHYS_CURATION.out.curated, failOnMismatch: true, failOnDuplicate: true )

    // Visualization (one task per job). Visualization and QC get only the preprocessed recording's description
    // (lazy, refers to the raw data), not the preprocessed traces folder.
    EPHYS_VISUALIZATION (
        ch_curated.map { meta, job, preprocessed, _binary, motion, viz, _pre_dp, _spikesorted, _sorted_motion, sort_dp, analyzer, unit_labels, _curation, _curated ->
            [ meta, job, descriptionOf( preprocessed ), viz, motion, analyzer, unit_labels, sort_dp ] + rowFiles[meta.row]
        },
        stepParams( [ 'visualization' ] )
    )

    // Quality control (one task per job): starts as soon as this job's steps are done, from its own outputs
    EPHYS_QUALITYCONTROL (
        ch_curated
            .join( EPHYS_VISUALIZATION.out.visualization, failOnMismatch: true, failOnDuplicate: true )
            .map { meta, job, preprocessed, _binary, motion, _viz, pre_dp, _spikesorted, sorted_motion, _sort_dp, analyzer, unit_labels, curation, _curated, visualization ->
                [ meta, job, descriptionOf( preprocessed ), motion, analyzer, sorted_motion, curation, unit_labels, visualization, pre_dp ] + rowFiles[meta.row]
            },
        stepParams( [ 'quality_control' ] )
    )

    // shortcut: the data_process topic has one item per job and step, so it is grouped per row only once every task
    // has run (no count to group by); fine while EPHYS_METADATA is quick, group by count if rows should not wait
    def ch_row_data_process = channel.topic('data_process')
        .map { meta, files -> [ meta.row, files ] }
        .groupTuple()
        .map { row, files -> [ rowMeta[row], files.flatten() ] }
    def ch_row_session = ch_rows.map { r -> [ r[0], r[6] ] }

    // Session-level AIND metadata, from small JSON files only: every step's data process (the data_process topic),
    // the visualization links, the job files and the session metadata
    EPHYS_METADATA (
        ch_row_session
            .join( ch_row_jobs, failOnMismatch: true )
            .join( ch_row_data_process, failOnMismatch: true )
            .join( perRow( EPHYS_VISUALIZATION.out.visualization, rowMeta ).map { meta, files -> [ meta, files.flatten() ] }, failOnMismatch: true ),
        stepParams( [ 'results_collector' ] )
    )

    // Quality control collection: one quality_control.json per row
    EPHYS_QCCOLLECTOR (
        perRow( EPHYS_QUALITYCONTROL.out.json, rowMeta ).join( perRow( EPHYS_QUALITYCONTROL.out.figures , rowMeta ), failOnMismatch: true ),
        stepParams( [] )
    )

    // NWB: the LFP per stream in parallel (alongside sorting), one NWB file per block/segment, then the units added
    // from each job's analyzer (read in place) and curation labels
    def ch_lfp = ch_rows.map { r -> [ r[0], [] ] }
    if( params.nwb_ecephys.write_lfp ) {
        // a stream's jobs (its segments and shanks), as soon as job dispatch has planned them
        NWB_LFP (
            ch_jobs
                .map { meta, job ->
                    [ groupKey( [ id: meta.stream, row: meta.row, acquisition: meta.acquisition, row_streams: meta.row_streams ], meta.stream_jobs ), job ]
                }
                .groupTuple()
                .map { key, jobs -> [ key.getGroupTarget(), jobs.sort { f -> f.name }, rowFiles[key.getGroupTarget().row][1] ] },
            stepParams( [ 'nwb_ecephys' ] )
        )
        // the row's LFP Zarrs (locations, read in place), once all its streams are done; sorted, as they arrive in any
        // order and NWB_ECEPHYS hashes the list: unsorted, it reran (and NWB_UNITS after it) on -resume
        ch_lfp = NWB_LFP.out.lfp
            .map { meta, zarrs -> [ groupKey( rowMeta[meta.row], meta.row_streams ), [zarrs].flatten().collect { zarr -> zarr.toUriString() } ] }
            .groupTuple()
            .map { key, zarrs -> [ key.getGroupTarget(), zarrs.flatten().sort() ] }
    }
    NWB_ECEPHYS (
        ch_rows.map { r -> [ r[0], r[6], r[7] ] }
            .join( ch_row_jobs, failOnMismatch: true )
            .join( ch_lfp, failOnMismatch: true ),
        stepParams( [ 'nwb_ecephys' ] )
    )
    // the analyzers of the row's sorted jobs (a skipped job has a placeholder instead), once curation has written their
    // unit labels, and every job's unit labels. The analyzers are sorted, as they arrive in any order and NWB_UNITS
    // hashes the list (a val): unsorted, it reran on -resume
    def ch_row_analyzers = perRow( EPHYS_CURATION.out.analyzer.map { meta, analyzer -> [ meta, meta.status == 'ok' ? analyzer : null ] }, rowMeta )
        .map { meta, analyzers -> [ meta, analyzers.findAll { a -> a != null }.sort { a -> a.toString() } ] }
    def ch_row_unit_labels = perRow( EPHYS_CURATION.out.curated.map { meta, unit_labels, _curation, _curated -> [ meta, unit_labels ] }, rowMeta )
        .map { meta, unit_labels -> [ meta, unit_labels.flatten() ] }
    NWB_UNITS (
        ch_rows.map { r -> [ r[0], r[6], r[7] ] }
            .join( ch_row_jobs, failOnMismatch: true )
            .join( ch_row_analyzers, failOnMismatch: true )
            .join( ch_row_unit_labels, failOnMismatch: true )
            .join( NWB_ECEPHYS.out.nwb, failOnMismatch: true ),
        stepParams( [ 'nwb_units' ], [ spikesorting: [ sorter: sorter ] ] )
    )

    emit:
    // published by main.nf into outputDir (under meta.out), each job's files as soon as they exist
    preprocessed      = EPHYS_PREPROCESSING.out.recording.flatMap { meta, preprocessed, _binary, _motion, _viz, _pre_dp, _status ->
        descriptionOf( preprocessed ).collect { f -> [ meta, f ] }
    }
    motion            = EPHYS_PREPROCESSING.out.recording.flatMap { meta, _preprocessed, _binary, motion, _viz, _pre_dp, _status ->
        [motion].flatten().collect { f -> [ meta, f ] }
    }
    spikesorted       = SPIKESORT.out.sorted   // successful sorts only
        .filter { _meta, _sorted, _sorted_motion, _sort_dp, status -> status == 'ok' }
        .map { meta, sorted, _sorted_motion, _sort_dp, _status -> [ meta, sorted ] }
    spikesorted_motion = SPIKESORT.out.sorted.flatMap { meta, _sorted, sorted_motion, _sort_dp, _status ->
        [sorted_motion].flatten().collect { f -> [ meta, f ] }
    }
    postprocessed     = ch_labelled.map { meta, analyzer -> [ meta, file(analyzer) ] }   // with the unit labels
    curated           = EPHYS_CURATION.out.curated.flatMap { meta, _unit_labels, _curation, curated ->
        [curated].flatten().collect { f -> [ meta, f ] }
    }
    // per row: one file (or the quality_control folder) per item, each published to its own name
    results           = EPHYS_PROVENANCE.out.provenance
        .mix( EPHYS_METADATA.out.metadata, EPHYS_QCCOLLECTOR.out.json, EPHYS_QCCOLLECTOR.out.figures )
        .flatMap { meta, files -> [files].flatten().collect { f -> [ meta, f ] } }
    nwb               = NWB_UNITS.out.nwb.mix( NWB_UNITS.out.error )
        .flatMap { meta, files -> [files].flatten().collect { f -> [ meta, f ] } }
}

//
// The preprocessed recording's description only (preprocessed_<recording>.json / .pkl), without its traces folder
//
def descriptionOf(preprocessed) {
    return [preprocessed].flatten().findAll { f -> f.name.endsWith('.json') || f.name.endsWith('.pkl') }
}

//
// Per-job items [ meta, item ] gathered per row: [ row meta, [ one item per job ] ], as soon as the row's jobs are done
//
def perRow(ch, rowMeta) {
    return ch
        .map { meta, item -> [ groupKey( rowMeta[meta.row], meta.row_jobs ), item ] }
        .groupTuple()
        .map { key, items -> [ key.getGroupTarget(), items ] }
}

//
// A job's meta, from its job_<recording>.json: <recording> is <stream>_recording[<segment>][_group<shank>]
// (bin/job_dispatch.py)
//
def jobMeta(row, job, int row_jobs) {
    def recording = job.name.replaceFirst(~'^job_', '').replaceFirst(~'\\.json$', '')
    def parts = recording.tokenize('_')
    def shank = parts.last().startsWith('group') ? parts.last().substring(5) : null
    def segment = parts.findAll { part -> part.startsWith('recording') }.last().substring(9)
    def stream = recording.replaceFirst(~'_recording\\d*(_group\\d+)?$', '')
    return [ id: recording, row: row.id, out: row.out, acquisition: row.acquisition, stream: stream, segment: segment ?: null, shank: shank, row_jobs: row_jobs ]
}
