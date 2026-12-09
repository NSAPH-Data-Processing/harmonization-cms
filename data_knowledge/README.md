# Data knowledge base

`data_knowledge/` keeps project facts, shared vocabulary, evidence links, and
workflow rendering rules separate from the harmonization runner. Add one
project context package per source product or data project. The same workflow
profile can then render a different dataset YAML from a different context and
selected column list.

## Layout

- `registry.yaml` maps short context IDs to project packages and workflow IDs
  to workflow profiles.
- `lexicon.yaml` defines canonical output names, terms, and aliases shared
  across projects. For example, `icd_dgns_cd` maps to the canonical
  harmonized name `diagnoses`.
- `workflows/<id>.yaml` defines the renderer and output paths for workflow
  artifacts.
- `projects/<id>/context.yaml` records product identity, grain, years,
  artifact names, source layout status, and project constraints.
- `projects/<id>/fields.yaml` records each selectable output variable, its
  mapping, evidence status, and resource IDs.
- `projects/<id>/resources.yaml` catalogs local notes, authoritative
  documentation, schema inventories, and other evidence.

Keep evidence status explicit. Statuses distinguish public variable
documentation, an existing repository mapping, and requested fields whose
source presence is still unknown. A `*_schema_unverified` status means the
project's parsed Parquet schema has not been inspected. A missing schema, path,
or definition remains unresolved; do not fill it with a guess. Store approved
schema inventories as versioned resources and update their status and paths
when available.

## Use the YAML creation tool

List available contexts:

```bash
python -m harmonizecms.yaml_creation list-contexts
```

Inspect a project package and selected mappings for an agent:

```bash
python -m harmonizecms.yaml_creation inspect medicare_partb_outpatient \
  --columns bene_id clm_from_dt diagnoses --include-local-resources
```

The MedPAR context shares canonical terms such as `bene_id` and `diagnoses`,
while carrying its own source candidates, date casts, and diagnosis layouts:

```bash
python -m harmonizecms.yaml_creation inspect medicare_medpar_inpatient \
  --columns bene_id admission_date discharge_date diagnoses
```

Render only the requested fields into a preview project tree:

```bash
python -m harmonizecms.yaml_creation generate medicare_partb_outpatient \
  --columns bene_id clm_from_dt diagnoses \
  --output-dir /tmp/partb-config-preview
```

An agent request can be as short as: “Use YAML creation with the
`medicare_partb_outpatient` context; select `bene_id`, `clm_from_dt`, and
`diagnoses`; write the generated configs to `/tmp/partb-config-preview`.”

The command writes dataset and datapaths YAML under the output directory using
the selected workflow profile. Existing files are left untouched unless
`--force` is supplied. Review generated mappings against the included source
evidence and actual parsed schemas before placing them in the active `conf/`
tree or running harmonization. The tool does not infer schema facts, invent
paths, update runner configuration, or execute a workflow.

Install the project to expose the `yaml-creation` command. Run it from the
repository root, or pass `--knowledge-root` when using a context directory
elsewhere.

## Add a project context

1. Add the project ID and `context.yaml` path to `registry.yaml`.
2. Create `context.yaml`, `fields.yaml`, and `resources.yaml` following the
   Part B example. Reference shared concepts from `lexicon.yaml` and cite
   evidence by resource ID.
3. Set the context's `workflow_id` to an existing workflow profile, or add a
   workflow profile and renderer support for its output format.
4. Mark unresolved product details, layouts, types, date encodings, and
   year-specific fields as unverified. Keep only supported YAML keys in each
   workflow mapping.
5. Generate a preview with an explicit `--columns` list, review it, and then
   copy or render it into the active project configuration.

The initial Part B and MedPAR context packs keep project details separate
while sharing canonical output names. Part B source details also remain in
`partb_outpatient_context.md`; parsed Parquet schema inventories and approved
input paths are not present in this workspace.
