# Dashboard Pages and API Integration

## Available and integrated endpoints

| Page | FastAPI endpoints |
|---|---|
| Overview | `GET /api/v1/overview`, `GET /api/v1/quality/statistics`, `GET /api/v1/observability/pipeline-trends`, `GET /api/v1/ingestion/batches`, `GET /api/v1/issues` |
| Pipelines | `GET /api/v1/pipelines`, `/pipelines/{id}`, `/pipelines/{id}/runs`, `/pipelines/runs/{run_id}/tasks`, `POST /pipelines/{id}/trigger` |
| Ingestion | `GET /api/v1/ingestion/sources`, `/batches`, `/rejected-records` |
| Datasets | `GET /api/v1/datasets`, `/datasets/{dataset_name}` |
| Data Quality | `GET /api/v1/quality/rules`, `/checks`, `/statistics` |
| Observability | `GET /api/v1/observability/freshness`, `/volumes`, `/pipeline-trends`, `/schemas/{dataset}` |
| Issues | `GET /api/v1/issues`, `PATCH /api/v1/issues/{issue_id}` |
| CDC | `GET /api/v1/cdc/connectors`, `/consumer`, `/topics`, `/events`, `/health` |
| Lineage | `GET /api/v1/lineage?dataset=...`, `/lineage/transformations` |
| Settings | No dedicated backend call; displays local theme and API configuration |

## Missing or limited contracts

- The lineage endpoint has persisted nodes and edges only for datasets that have batches or transformations. It does not provide a complete fictional graph.
- CDC lag is not guaranteed by the backend. Unavailable lag values are left unavailable.
- Dataset storage-layer information is not exposed by the catalogue endpoint; Bronze/Silver/Gold presentation should come from transformation and observability records.
- Observability schema history is available, but no combined UI diff view was required for backend compatibility.
- Ingestion trigger is implemented in the API, but the dashboard intentionally exposes only a read-oriented ingestion interface unless a later UI workflow is added.

No frontend mock-data fallback is used for final dashboard rendering.
