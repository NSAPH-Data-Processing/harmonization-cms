"""Build harmonizecms YAML artifacts from versioned data-knowledge packages."""

from __future__ import annotations

import argparse
import copy
import sys
from pathlib import Path
from typing import Any

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
SUPPORTED_MAPPING_KEYS = {
    "source",
    "type",
    "description",
    "cast",
    "kind",
    "source_array",
    "source_component_sets",
    "source_components",
    "element_cast",
    "drop_nulls",
    "optional",
    "reference",
}


class KnowledgeBaseError(ValueError):
    """Raised when a knowledge package is incomplete or inconsistent."""


def _read_yaml(path: Path) -> dict[str, Any]:
    try:
        with path.open("r", encoding="utf-8") as stream:
            value = yaml.safe_load(stream)
    except FileNotFoundError as exc:
        raise KnowledgeBaseError(f"Knowledge resource not found: {path}") from exc
    except yaml.YAMLError as exc:
        raise KnowledgeBaseError(f"Invalid YAML in {path}: {exc}") from exc

    if not isinstance(value, dict):
        raise KnowledgeBaseError(f"Expected a YAML mapping in {path}.")
    return value


def _knowledge_path(root: Path, relative_path: str) -> Path:
    candidate = (root / relative_path).resolve()
    resolved_root = root.resolve()
    if not candidate.is_relative_to(resolved_root):
        raise KnowledgeBaseError(f"Knowledge file escapes the knowledge base: {relative_path}")
    return candidate


def _load_package(knowledge_root: Path, project_id: str) -> dict[str, Any]:
    registry = _read_yaml(knowledge_root / "registry.yaml")
    projects = registry.get("projects") or {}
    workflows = registry.get("workflows") or {}
    project_entry = projects.get(project_id)
    if not isinstance(project_entry, dict) or not project_entry.get("context"):
        available = ", ".join(sorted(projects)) or "none"
        raise KnowledgeBaseError(
            f"Unknown project context {project_id!r}. Available contexts: {available}."
        )

    context_path = _knowledge_path(knowledge_root, str(project_entry["context"]))
    context = _read_yaml(context_path)
    project_dir = context_path.parent
    knowledge = context.get("knowledge") or {}

    fields_path = (project_dir / str(knowledge.get("fields", "fields.yaml"))).resolve()
    resources_path = (project_dir / str(knowledge.get("resources", "resources.yaml"))).resolve()
    lexicon_path = (project_dir / str(knowledge.get("lexicon", "../../lexicon.yaml"))).resolve()
    fields_doc = _read_yaml(fields_path)
    resources_doc = _read_yaml(resources_path)
    lexicon_doc = _read_yaml(lexicon_path)
    fields = fields_doc.get("fields") or {}
    resources = resources_doc.get("resources") or {}
    lexicon = lexicon_doc.get("terms") or {}

    for field_name, field in fields.items():
        if not isinstance(field, dict):
            raise KnowledgeBaseError(f"Field definition {field_name!r} must be a mapping.")
        evidence = field.get("evidence") or {}
        unknown_resources = sorted(set(evidence.get("resources") or []) - set(resources))
        if unknown_resources:
            raise KnowledgeBaseError(
                f"Field {field_name!r} refers to unknown resources: {', '.join(unknown_resources)}."
            )
        term_name = field.get("lexicon_term")
        if term_name and term_name not in lexicon:
            raise KnowledgeBaseError(f"Field {field_name!r} refers to unknown lexicon term {term_name!r}.")

    workflow_id = str(context.get("workflow_id", ""))
    workflow_entry = workflows.get(workflow_id)
    if not isinstance(workflow_entry, dict) or not workflow_entry.get("path"):
        raise KnowledgeBaseError(f"Workflow {workflow_id!r} is not registered.")
    workflow_path = _knowledge_path(knowledge_root, str(workflow_entry["path"]))
    workflow = _read_yaml(workflow_path)

    if context.get("project_id") != project_id:
        raise KnowledgeBaseError(
            f"Registry ID {project_id!r} does not match context project_id "
            f"{context.get('project_id')!r}."
        )
    if workflow.get("workflow_id") != workflow_id:
        raise KnowledgeBaseError(
            f"Registry workflow {workflow_id!r} does not match {workflow_path}."
        )

    return {
        "project_id": project_id,
        "project_dir": project_dir,
        "context": context,
        "fields": fields,
        "resources": resources,
        "lexicon": lexicon,
        "workflow": workflow,
    }


def _select_columns(package: dict[str, Any], columns: list[str] | None) -> list[str]:
    available = package["fields"]
    selected = list(columns) if columns else list(available)
    if len(selected) != len(set(selected)):
        raise KnowledgeBaseError("The selected column list contains duplicates.")

    lexicon = package["lexicon"]
    for name in selected:
        field = available.get(name)
        if not isinstance(field, dict):
            raise KnowledgeBaseError(f"Column {name!r} is not defined in this project context.")
        term_name = field.get("lexicon_term")
        term = lexicon.get(term_name) if term_name else None
        if not isinstance(term, dict):
            raise KnowledgeBaseError(f"Column {name!r} refers to unknown lexicon term {term_name!r}.")
        preferred_name = term.get("preferred_output_name")
        if preferred_name and preferred_name != name:
            raise KnowledgeBaseError(
                f"Column {name!r} does not use its canonical lexicon name {preferred_name!r}."
            )
        mapping = field.get("mapping")
        if not isinstance(mapping, dict) or not mapping:
            raise KnowledgeBaseError(f"Column {name!r} has no mapping definition.")
        unsupported = sorted(set(mapping) - SUPPORTED_MAPPING_KEYS)
        if unsupported:
            raise KnowledgeBaseError(
                f"Column {name!r} uses unsupported mapping keys: {', '.join(unsupported)}."
            )
        if mapping.get("kind") == "array":
            if not (mapping.get("source_array") or mapping.get("source_component_sets") or mapping.get("source_components")):
                raise KnowledgeBaseError(f"Array column {name!r} has no source definition.")
        elif not mapping.get("source"):
            raise KnowledgeBaseError(f"Scalar column {name!r} has no source definition.")
    return selected


def _yaml_text(value: dict[str, Any]) -> str:
    return yaml.safe_dump(value, sort_keys=False, allow_unicode=True, width=100)


def _render_artifacts(
    package: dict[str, Any],
    selected_columns: list[str],
    artifact_names: list[str],
) -> dict[str, str]:
    context = package["context"]
    workflow = package["workflow"]
    if workflow.get("renderer") != "harmonizecms":
        raise KnowledgeBaseError(
            f"Unsupported renderer {workflow.get('renderer')!r}; add a renderer before using this workflow."
        )

    dataset = context.get("dataset") or {}
    datapaths = context.get("datapaths") or {}
    artifacts = workflow.get("artifacts") or {}
    rendered: dict[str, str] = {}

    if "dataset" in artifact_names:
        dataset_yaml = {
            "table_name": dataset.get("table_name"),
            "description": dataset.get("description"),
            "path_pattern": copy.deepcopy(dataset.get("path_pattern", [])),
            "columns": [
                {name: copy.deepcopy(package["fields"][name]["mapping"])}
                for name in selected_columns
            ],
        }
        if not dataset_yaml["table_name"]:
            raise KnowledgeBaseError("Project context dataset.table_name is required.")
        rendered["dataset"] = _yaml_text(dataset_yaml)

    if "datapaths" in artifact_names:
        datapaths_yaml = {
            "name": datapaths.get("profile_name"),
            "dirs": copy.deepcopy(datapaths.get("dirs", {})),
        }
        if not datapaths_yaml["name"]:
            raise KnowledgeBaseError("Project context datapaths.profile_name is required.")
        rendered["datapaths"] = _yaml_text(datapaths_yaml)

    for name in artifact_names:
        if name not in artifacts:
            raise KnowledgeBaseError(f"Workflow artifact {name!r} is not configured.")
    return rendered


def _output_paths(
    package: dict[str, Any],
    artifact_names: list[str],
    output_dir: Path,
) -> dict[str, Path]:
    context = package["context"]
    dataset = context.get("dataset") or {}
    datapaths = context.get("datapaths") or {}
    artifact_templates = package["workflow"].get("artifacts") or {}
    substitutions = {
        "dataset_dir": str(dataset.get("dataset_dir", "")),
        "dataset_file": str(dataset.get("dataset_file", "")),
        "profile_name": str(datapaths.get("profile_name", "")),
    }
    paths: dict[str, Path] = {}
    root = output_dir.resolve()

    for name in artifact_names:
        item = artifact_templates.get(name)
        if not isinstance(item, dict) or not item.get("path"):
            raise KnowledgeBaseError(f"Workflow artifact {name!r} needs an output path.")
        try:
            relative = Path(str(item["path"]).format(**substitutions))
        except (KeyError, ValueError) as exc:
            raise KnowledgeBaseError(f"Invalid output path template for artifact {name!r}.") from exc
        target = (root / relative).resolve()
        if not target.is_relative_to(root):
            raise KnowledgeBaseError(f"Output path escapes the requested output directory: {relative}")
        paths[name] = target
    return paths


def _list_contexts(knowledge_root: Path) -> dict[str, Any]:
    registry = _read_yaml(knowledge_root / "registry.yaml")
    projects = registry.get("projects") or {}
    result = []
    for project_id, entry in projects.items():
        context_path = _knowledge_path(knowledge_root, str(entry["context"]))
        context = _read_yaml(context_path)
        result.append(
            {
                "id": project_id,
                "title": context.get("title"),
                "workflow_id": context.get("workflow_id"),
            }
        )
    return {"projects": result}


def _inspect_package(
    package: dict[str, Any],
    selected_columns: list[str],
    include_local_resources: bool,
) -> dict[str, Any]:
    fields = {
        name: copy.deepcopy(package["fields"][name])
        for name in selected_columns
    }
    terms = {
        package["fields"][name]["lexicon_term"]: copy.deepcopy(
            package["lexicon"][package["fields"][name]["lexicon_term"]]
        )
        for name in selected_columns
    }
    resources = copy.deepcopy(package["resources"])

    if include_local_resources:
        for resource in resources.values():
            resource_path = resource.get("path") if isinstance(resource, dict) else None
            if not resource_path:
                continue
            resolved = (package["project_dir"] / str(resource_path)).resolve()
            if resolved.is_file():
                resource["local_content"] = resolved.read_text(encoding="utf-8")
            else:
                resource["local_content"] = None
                resource["local_content_status"] = "not_found"

    return {
        "project": package["context"],
        "workflow": package["workflow"],
        "selected_columns": selected_columns,
        "lexicon_terms": terms,
        "field_mappings": fields,
        "resources": resources,
    }


def build_parser() -> argparse.ArgumentParser:
    cwd_knowledge_root = Path.cwd() / "data_knowledge"
    default_knowledge_root = (
        cwd_knowledge_root if (cwd_knowledge_root / "registry.yaml").is_file()
        else REPOSITORY_ROOT / "data_knowledge"
    )
    parser = argparse.ArgumentParser(
        prog="yaml-creation",
        description="Inspect data knowledge contexts and render harmonizecms YAML artifacts.",
    )
    parser.add_argument(
        "--knowledge-root",
        type=Path,
        default=default_knowledge_root,
        help="Data knowledge base directory (default: repository data_knowledge/).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("list-contexts", help="List registered project contexts.")

    inspect_parser = subparsers.add_parser(
        "inspect", help="Bundle project facts, selected field mappings, and resources for an agent."
    )
    inspect_parser.add_argument("project_id")
    inspect_parser.add_argument("--columns", nargs="+", help="Canonical output column names.")
    inspect_parser.add_argument(
        "--include-local-resources",
        action="store_true",
        help="Include text for local resource files listed by the context.",
    )

    generate_parser = subparsers.add_parser(
        "generate", help="Render selected fields into dataset and datapaths YAML files."
    )
    generate_parser.add_argument("project_id")
    generate_parser.add_argument("--columns", nargs="+", help="Canonical output column names.")
    generate_parser.add_argument(
        "--artifacts",
        nargs="+",
        choices=("dataset", "datapaths"),
        default=("dataset", "datapaths"),
        help="Artifacts to render (default: dataset datapaths).",
    )
    generate_parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path.cwd(),
        help="Root directory for generated conf/ files (default: current directory).",
    )
    generate_parser.add_argument(
        "--force",
        action="store_true",
        help="Replace existing artifact files after all targets are checked.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    knowledge_root = args.knowledge_root.resolve()

    try:
        if args.command == "list-contexts":
            sys.stdout.write(_yaml_text(_list_contexts(knowledge_root)))
            return 0

        package = _load_package(knowledge_root, args.project_id)
        selected_columns = _select_columns(package, args.columns)

        if args.command == "inspect":
            bundle = _inspect_package(package, selected_columns, args.include_local_resources)
            sys.stdout.write(_yaml_text(bundle))
            return 0

        artifact_names = list(dict.fromkeys(args.artifacts))
        if "dataset" in artifact_names and not args.columns:
            raise KnowledgeBaseError("Pass an explicit --columns list when generating a dataset mapping.")
        rendered = _render_artifacts(package, selected_columns, artifact_names)
        paths = _output_paths(package, artifact_names, args.output_dir)

        existing = [str(path) for path in paths.values() if path.exists()]
        if existing and not args.force:
            raise KnowledgeBaseError(
                "Refusing to replace existing files without --force: " + ", ".join(existing)
            )

        for name, path in paths.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(rendered[name], encoding="utf-8")
            print(path)
        return 0
    except (KnowledgeBaseError, OSError) as exc:
        parser.exit(2, f"{parser.prog}: error: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
