/*
 * Parameter helpers called from main.nf: dotted/App Panel text values converted to the schema's types, unknown keys
 * in open sections reported, and the key order Nextflow loses when merging a -params-file restored; and stepParams, each
 * step's parameters, called from workflows/aind_ephys.nf.
 */

// Dotted names that arrive as flat top-level keys moved into the nested parameters, in place: Nextflow nests dotted
// command-line parameters (--a.b x), but keeps a -params-file's dotted keys ({"a.b": "x"}) as they are, and Code
// Ocean passes its App Panel that way
def nestParams(Map values) {
    values.keySet().findAll { key -> key.contains('.') }.toList().each { key ->
        def keys = key.tokenize('.')
        def parent = values
        keys[0..-2].each { k ->
            if( !(parent[k] instanceof Map) ) parent[k] = [:]
            parent = parent[k]
        }
        parent[keys[-1]] = values.remove(key)
    }
}

// Parameter values given as text (dotted command-line parameters, the Code Ocean App Panel) converted in place to the
// type the schema gives them: null, true/false, numbers, comma-separated lists (or a JSON list) and JSON objects. A
// value that does not convert is left as it is, for validateParameters() to report.
def typeParams(Map values, Map node, Map root) {
    node = schemaNode( node, root )
    // Nextflow turns a kebab-case name in a dotted parameter into camelCase (--curation.bombcell.non-somatic.<key>
    // arrives as nonSomatic): put it back under the schema's name
    values.keySet().toList().each { key ->
        def kebab = key.replaceAll(/[A-Z]/) { c -> '-' + c.toLowerCase() }
        if( kebab != key && node?.properties?.containsKey(kebab) && !node.properties.containsKey(key) ) {
            def value = values.remove(key)
            values[kebab] = values[kebab] instanceof Map && value instanceof Map ? mergeOrder( values[kebab], value ) : value
        }
    }
    values.keySet().toList().each { key ->
        def value = values[key]
        def child = schemaNode( node?.properties?.get(key) ?: (node?.additionalProperties instanceof Map ? node.additionalProperties : null), root )
        if( value instanceof Map ) {
            typeParams( value, child, root )
        }
        else if( value instanceof String && child ) {
            def typed = fromText( value, child, root )
            // a top-level command-line value (e.g. --input null) is read-only: it is replaced only once removed
            values.remove(key)
            values[key] = typed
        }
    }
}

def fromText(String text, Map node, Map root) {
    def types = node.type instanceof List ? node.type : [ node.type ]
    if( 'null' in types && text == 'null' ) return null
    if( 'string' in types ) return text
    if( 'boolean' in types && text in [ 'true', 'false' ] ) return text == 'true'
    if( ('integer' in types || 'number' in types) && text.isInteger() ) return text.toInteger()
    if( 'number' in types && text.isNumber() ) return text.toBigDecimal()
    if( ('array' in types && text.startsWith('[')) || ('object' in types && text.startsWith('{')) ) {
        return new groovy.json.JsonSlurper().parseText( text )
    }
    if( 'array' in types ) {
        def items = schemaNode( node.items ?: [:], root )
        return text.tokenize(',')*.trim().collect { item -> items.type ? fromText( item, items, root ) : item }
    }
    return text
}

// Keys the schema does not declare in sections that accept extra keys (e.g. a typo under preprocessing): a warning, as
// validation lets them through. Strict sections are left to validateParameters(), free-form objects are not checked.
def warnUnknownKeys(Map values, Map node, Map root, String path = '') {
    node = schemaNode( node, root )
    if( !node?.properties ) return
    values.each { key, value ->
        def key_path = path ? "${path}.${key}" : "${key}"
        if( node.properties.containsKey(key) ) {
            if( value instanceof Map ) warnUnknownKeys( value, node.properties[key], root, key_path )
        }
        else if( node.additionalProperties != false && !(node.additionalProperties instanceof Map) ) {
            log.warn "Unknown parameter '${key_path}': not in nextflow_schema.json, it may be ignored (known: ${node.properties.keySet().join(', ')})"
        }
    }
}

// a schema node with its $ref (#/$defs/<name>) resolved
def schemaNode(Map node, Map root) {
    if( !node?.get('$ref') ) return node
    def target = node['$ref'].replaceFirst('^#/', '').tokenize('/').inject( root ) { n, k -> n[k] }
    return target + node.findAll { k, _v -> k != '$ref' }
}

//
// Key order of every parameter map, as written in assets/default_params.json and then in the -params-file. Nextflow
// loses it when it merges a -params-file into the defaults, and order matters: the steps of
// preprocessing.custom_preprocessing_pipeline are applied in the order given.
//
def keyOrder(Map defaults) {
    def order = defaults
    // shortcut: the -params-file path is read from the command line (a path with spaces is not found); use Nextflow's
    // own value if it ever exposes it
    def args = workflow.commandLine.tokenize(' ')
    def at = args.findIndexOf { a -> a == '-params-file' || a.startsWith('-params-file=') }
    if( at < 0 ) return order
    def path = args[at].contains('=') ? args[at].substring(args[at].indexOf('=') + 1) : args[at + 1]
    def text = file( path.replaceAll(/^['"]|['"]$/, '') ).text
    def given = path ==~ /.*\.(?i)ya?ml['"]?$/ ? new org.yaml.snakeyaml.Yaml().load( text ) : new groovy.json.JsonSlurper().parseText( text )
    return mergeOrder( order, given )
}

def mergeOrder(Map base, Map over) {
    def out = new LinkedHashMap( base )
    over.each { k, v -> out[k] = out[k] instanceof Map && v instanceof Map ? mergeOrder( out[k], v ) : v }
    return out
}

// every nested map of values reordered in place (included workflows hold their own copy of the top-level params map,
// but share the nested maps): keys in the given order first, then the others (e.g. from dotted parameters)
def orderParams(Map values, Map order) {
    values.each { k, v ->
        if( v instanceof Map ) {
            def sub = order?.get(k) instanceof Map ? order[k] : [:]
            orderParams( v, sub )
            def keys = (sub.keySet().findAll { s -> v.containsKey(s) } + v.keySet()).unique()
            def ordered = keys.collectEntries { s -> [ (s): v[s] ] }
            v.clear()
            v.putAll( ordered )
        }
    }
}

// One session without a sample sheet, as a sample sheet row: the data at input_url (Code Ocean passes the data asset
// mounted as `input` this way) or else at the DATA_PATH environment variable (as in 1.5), in the format
// job_dispatch.input. [] is an empty field, as nf-schema gives it.
def singleSession(Map values) {
    def path = values.input_url ?: System.getenv('DATA_PATH')
    if( !path ) {
        error "No input: pass a sample sheet (--input <samplesheet.csv>) or one session (--input_url <s3:// URI or path>, or set DATA_PATH)"
    }
    path = path.toString().replaceAll('/+$', '')
    if( !(path ==~ /^(\w+:\/\/|\/)\S.*$/) ) {
        error "input_url / DATA_PATH must be an s3:// URI or an absolute path: ${path}"
    }
    return [ [ [ id: path.tokenize('/')[-1] ], values.job_dispatch.input, path, [], [], [] ] ]
}

//
// A step's params.json (JSON text): global_job_kwargs, logging and the given sections of the parameters, in the layout of
// assets/default_params.json, plus any extra entries. Only these go into the task's hash, so changing another step's
// parameters does not invalidate it on -resume.
//
def stepParams(List sections, Map extra = [:]) {
    return groovy.json.JsonOutput.prettyPrint( groovy.json.JsonOutput.toJson( params.subMap( [ 'global_job_kwargs', 'logging' ] + sections ) + extra ) )
}
