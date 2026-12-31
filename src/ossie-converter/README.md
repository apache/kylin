# Kylin - Apache Ossie Semantic Converter

Lightweight, zero-Spark/zero-Hadoop Java library for bidirectional conversion between **Apache Kylin 5** models (`NDataModel`) and **Apache Ossie (0.3.0.dev0)** portable semantic models (`*.ossie.yaml`), paired with a **Kylin Sidecar Binding** (`*.kylin.yaml`).

- **Minimal dependencies**: only `jackson-databind` and `snakeyaml`.
- **Strict Ossie schema validation**: built-in validator aligned with `core-spec/ossie-schema.json` (`0.3.0.dev0`).
- **Clean separation of concerns**:
  - `*.ossie.yaml` — portable semantic model (`datasets`, `fields`, `relationships`, `metrics`, `ai_context`)
  - `*.kylin.yaml` — Kylin-specific physical binding (`partition`, `segment_config`, `filter_condition`, join types, non-equi joins, exact measure implementations, column IDs/physical datatypes, governance RLS/CLS placeholders, acceleration target)

## Build & Test

```bash
mvn -pl src/ossie-converter test
```

## Web UI & HTTP API

### Model List UI (`kystudio`)
In the Model List action menu (**More Actions → Export Ossie**), users can download `<project>_<alias>_<timestamp>_ossie.zip` containing:
- `<alias>.ossie.yaml`
- `<alias>.kylin.yaml`
- `<alias>.export-report.json`

### REST Endpoints (`kylin-metadata-server`)

1. **Export Ossie (UI / by model ID)**:
   ```text
   GET /kylin/api/models/{model_id}/export_ossie?project={project}&format=zip|yaml
   ```
2. **Export Ossie (Open API / by model name)**:
   ```bash
   curl -H "Accept: application/vnd.apache.kylin-v4-public+json" \
     "http://localhost:7070/kylin/api/models/{model_name}/export_ossie?project={project}&format=zip" \
     -o model_ossie.zip
   ```
3. **Validate Ossie YAML/JSON**:
   ```text
   POST /kylin/api/models/validate_ossie
   Content-Type: text/plain (raw Ossie YAML or JSON)
   ```
4. **Preview Import Ossie (+ optional Sidecar) & Schema Diff**:
   ```text
   POST /kylin/api/models/preview_import_ossie?project={project}
   Content-Type: application/json
   Body: { "ossie_yaml": "...", "sidecar_yaml": "..." }
   ```
   Returns the converted Kylin model JSON preview and `ConversionReport` (including `SchemaDiff` and `breakingChanges` if a model with the same alias already exists in the project).
