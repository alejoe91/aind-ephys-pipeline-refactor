#!/usr/bin/env python3
"""Write the Code Ocean App Panel (.codeocean/app-panel.json) from the pipeline's parameter schema.

Code Ocean passes only the parameters listed in its App Panel, each as `--<param_name> <value>` text. Every value of
pipeline/nextflow_schema.json gets its own entry, named by its dotted path
(e.g. postprocessing.extensions.amplitude_scalings.handle_collisions), which Nextflow turns back into the nested
parameter. Defaults come from pipeline/assets/default_params.json, with the Code Ocean overrides of
pipeline/assets/codeocean_params.json merged over it (Code Ocean passes every field, so these are its defaults); main.nf
converts the text to the schema's types.

- enums and booleans: a list to pick from; everything else: text
- lists: comma-separated text; free-form objects (e.g. job_kwargs) and nested lists: JSON text
- left out: keys marked "hidden" in the schema (not used by this pipeline, and pipeline_version), keys with no default (e.g. optional metric
  params: set them with -params-file) and empty-text defaults: Nextflow reads `--<name> ''` as `true`, so a field must
  never be blank
- the session is the data asset mounted as `input` (Code Ocean passes its S3 location as --input_url), in the format
  job_dispatch.input, unless the optional sample sheet field (--input, default `null`) points to a CSV
- grouped in Code Ocean's "categories": one per top-level section, one per sorter (spikesorting.<sorter>), and
  "Pipeline options" first (FIRST and top-level values)
- entries other than "parameters" and "categories" in an existing app-panel.json (e.g. datasets) are kept

Usage:
    python tests/build_app_panel.py           # write .codeocean/app-panel.json
    python tests/build_app_panel.py --check   # exit 1 if it is out of date (CI)
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCHEMA = REPO_ROOT / "pipeline" / "nextflow_schema.json"
DEFAULTS = REPO_ROOT / "pipeline" / "assets" / "default_params.json"
CODEOCEAN = REPO_ROOT / "pipeline" / "assets" / "codeocean_params.json"   # Code Ocean overrides of DEFAULTS
PANEL = REPO_ROOT / ".codeocean" / "app-panel.json"
FIRST = ["spikesorting.sorter", "job_dispatch.input"]   # shown at the top of the panel


def resolve(node, schema):
    """The schema node with its $ref (#/$defs/<name>) resolved."""
    while isinstance(node, dict) and "$ref" in node:
        target = schema
        for key in node["$ref"].lstrip("#/").split("/"):
            target = target[key]
        node = {**target, **{k: v for k, v in node.items() if k != "$ref"}}
    return node or {}


def as_text(value):
    """A default as the text Code Ocean passes on the command line."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, list) and all(not isinstance(v, (dict, list)) for v in value):
        return ",".join(as_text(v) for v in value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


def leaves(node, value, path, schema):
    """(dotted path, schema node, default) of every value under node, in schema order."""
    node = resolve(node, schema)
    if node.get("hidden") or value == "":
        return
    props = node.get("properties")
    if props and isinstance(value, dict) and value:
        # declared keys, then keys only in the defaults (sections that allow extra keys)
        for key in [k for k in props if k in value] + [k for k in value if k not in props]:
            yield from leaves(props.get(key, {}), value[key], path + [key], schema)
    else:
        # a value, or an object given whole as JSON text (free-form, or empty by default like job_kwargs)
        yield ".".join(path), node, value


def merge(base, over, path=""):
    """over merged into base key by key; (base, dotted paths of over's values)."""
    paths = []
    for key, value in over.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict) and value:
            paths += merge(base[key], value, f"{path}{key}.")[1]
        else:
            base[key] = value
            paths.append(path + key)
    return base, paths


def category(path, schema):
    """(id, name, description) of the panel section a value's dotted path belongs to."""
    if path in FIRST or "." not in path:
        return "pipeline_options", "Pipeline options", "Spike sorter, input format and optional sample sheet."
    keys = path.split(".")
    node = resolve(schema["properties"][keys[0]], schema)
    if keys[0] == "spikesorting" and keys[1] in node["properties"]:
        sorter = resolve(node["properties"][keys[1]], schema)
        description = f"{sorter.get('description', '')} Used only when spikesorting.sorter = {keys[1]}.".strip()
        return f"spikesorting_{keys[1]}", f"Spike sorting: {keys[1]}", description
    return keys[0], keys[0].replace("_", " ").capitalize(), node.get("description", "")


def entry(name, node, default):
    types = node.get("type") if isinstance(node.get("type"), list) else [node.get("type")]
    if types == [None] and isinstance(default, (dict, list)):
        types = ["object" if isinstance(default, dict) else "array"]
    choices = node.get("enum") or (["true", "false"] if types == ["boolean"] else None)
    hint = ""
    if "array" in types:
        hint = " (comma-separated list)"
    elif "object" in types:
        hint = " (JSON object)"
    if "null" in types:
        hint += " (null: none)"
    item = {
        "id": hashlib.sha1(name.encode()).hexdigest()[:16],   # stable across regenerations
        "name": name,
        "param_name": name,
        "description": (node.get("description", "") + hint).strip(),
        "type": "list" if choices else "text",
        "value_type": "string",
        "default_value": as_text(default),
    }
    if choices:
        item["extra_data"] = [as_text(c) for c in choices]
    return item


def build():
    schema = json.loads(SCHEMA.read_text())
    defaults, overrides = merge(json.loads(DEFAULTS.read_text()), json.loads(CODEOCEAN.read_text()))
    params = {name: entry(name, node, default) for name, node, default in leaves(schema, defaults, [], schema)}
    # an override without a panel field would be silently dropped on Code Ocean
    missing = [p for p in overrides if p not in params]
    if missing:
        sys.exit(f"{CODEOCEAN.relative_to(REPO_ROOT)}: no App Panel field for {', '.join(missing)} (hidden, unknown or blank)")
    order = [n for n in FIRST if n in params] + [n for n in params if n not in FIRST]
    categories = {}
    for name in order:
        cat_id, cat_name, cat_description = category(name, schema)
        categories.setdefault(cat_id, {"id": cat_id, "name": cat_name, "description": cat_description})
        params[name] = {"id": params[name]["id"], "category": cat_id, **params[name]}
    # Code Ocean lists a category's parameters together: keep each category's parameters contiguous
    order.sort(key=lambda n: list(categories).index(params[n]["category"]))
    panel = json.loads(PANEL.read_text()) if PANEL.exists() else {"version": 1, "named_parameters": True}
    panel["categories"] = list(categories.values())
    panel["parameters"] = [params[n] for n in order]
    return json.dumps(panel, indent=4) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true", help="exit 1 if .codeocean/app-panel.json is out of date")
    args = parser.parse_args()
    text = build()
    if args.check:
        if not PANEL.exists() or PANEL.read_text() != text:
            sys.exit(f"{PANEL.relative_to(REPO_ROOT)} is out of date: run python tests/build_app_panel.py")
        print(f"{PANEL.relative_to(REPO_ROOT)} is up to date")
        return
    PANEL.parent.mkdir(exist_ok=True)
    PANEL.write_text(text)
    print(f"wrote {PANEL.relative_to(REPO_ROOT)} ({len(json.loads(text)['parameters'])} parameters)")


if __name__ == "__main__":
    main()
