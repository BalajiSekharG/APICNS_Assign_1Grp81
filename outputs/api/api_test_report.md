# Prefect API test report

- API base URL: `http://127.0.0.1:4200/api`
- Executed: 2026-12-02T15:01:24+00:00 UTC
- Result: **13/13 passed**

| # | Test | Method | Endpoint | Expected | Actual | Result | Time (ms) |
|---|---|---|---|---|---|---|---|
| 1 | List flows | POST | `/flows/filter` | 200 | 200 | PASS | 10.0 |
| 2 | Read flow by name | GET | `/flows/name/telco-churn-data-pipeline` | 200 | 200 | PASS | 6.1 |
| 3 | List deployments | POST | `/deployments/filter` | 200 | 200 | PASS | 19.9 |
| 4 | Read deployment by name | GET | `/deployments/name/telco-churn-data-pipeline/churn-pipeline-every-2-min` | 200 | 200 | PASS | 14.7 |
| 5 | Read deployment schedules | GET | `/deployments/982845de-7ae1-4a83-b6be-3a1538c60bdb/schedules` | 200 | 200 | PASS | 24.7 |
| 6 | List recent flow runs | POST | `/flow_runs/filter` | 200 | 200 | PASS | 9.9 |
| 7 | Count completed flow runs | POST | `/flow_runs/count` | 200 | 200 | PASS | 5.9 |
| 8 | List work pools | POST | `/work_pools/filter` | 200 | 200 | PASS | 4.1 |
| 9 | List artifacts | POST | `/artifacts/filter` | 200 | 200 | PASS | 4.8 |
| 10 | List logs | POST | `/logs/filter` | 200 | 200 | PASS | 6.3 |
| 11 | Trigger flow run from deployment | POST | `/deployments/982845de-7ae1-4a83-b6be-3a1538c60bdb/create_flow_run` | 201 | 201 | PASS | 27.3 |
| 12 | Read non-existent flow (negative) | GET | `/flows/6955ebdb-bb73-4540-91b3-b56454369682` | 404 | 404 | PASS | 3.7 |
| 13 | Invalid request body (negative) | POST | `/flow_runs/filter` | 422 | 422 | PASS | 2.6 |

## Sample requests and responses

### 1. List flows

`POST {PREFECT_API_URL}/flows/filter` -> **200**

Request body:
```json
{
  "limit": 5
}
```
Response body:
```json
[
  {
    "id": "98ef365c-ef87-4d54-ad7d-1b99d09c05ea",
    "created": "2026-12-02T14:58:37.879003Z",
    "updated": "2026-12-02T14:58:37.879011Z",
    "name": "eda-pipeline",
    "tags": [],
    "labels": {}
  },
  {
    "id": "5a48ddf4-d781-4f7b-8dfa-1228b097dc98",
    "created": "2026-12-02T14:58:36.627986Z",
    "updated": "2026-12-02T14:58:36.627993Z",
    "name": "preprocessing-pipeline",
    "tags": [],
    "labels": {}
  },
  "... 1 more items"
]
```

### 2. Read flow by name

`GET {PREFECT_API_URL}/flows/name/telco-churn-data-pipeline` -> **200**

Response body:
```json
{
  "id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
  "created": "2026-12-02T14:58:36.438828Z",
  "updated": "2026-12-02T14:58:36.438835Z",
  "name": "telco-churn-data-pipeline",
  "tags": [],
  "labels": {}
}
```

### 3. List deployments

`POST {PREFECT_API_URL}/deployments/filter` -> **200**

Request body:
```json
{
  "limit": 5
}
```
Response body:
```json
[
  {
    "id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
    "created": "2026-12-02T14:59:43.146779Z",
    "updated": "2026-12-02T14:59:43.143494Z",
    "name": "churn-pipeline-every-2-min",
    "version": "839115914af4dc4b216d593dea78e8cb",
    "description": "Runs pre-processing + EDA every 2 minutes",
    "flow_id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
    "paused": false,
    "schedules": [
      {
        "id": "20d9bac6-8ba0-4209-85a3-4544e8b1cb93",
        "created": "2026-12-02T14:59:43.167063Z",
        "updated": "2026-12-02T14:59:43.167070Z",
        "deployment_id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
        "schedule": {
          "interval": 120.0,
          "anchor_date": "2026-12-02T14:59:43.007783Z",
          "timezone": "UTC"
        },
        "active": true,
        "max_scheduled_runs": null,
        "parameters": {},
        "slug": null
      }
    ],
    "concurrency_limit": null,
    "global_concurrency_limit": null,
    "concurrency_options": null,
    "job_variables": {},
    "parameters": {
      "refresh_data": false,
      "imputation_strategy": "median",
      "normalization_method": "minmax"
    },
    "tags": [
      "dataops",
      "churn",
      "assignment"
    ],
    "labels": {
      "prefect.flow.id": "1890bbd7-c011-45b9-8e1d-23ef19b47242"
    },
    "work_queue_name": null,
    "work_queue_id": null,
    "last_polled": "2026-12-02T15:01:18.202643Z",
    "parameter_openapi_schema": {
      "title": "Parameters",
      "type": "o
... (truncated)
```

### 4. Read deployment by name

`GET {PREFECT_API_URL}/deployments/name/telco-churn-data-pipeline/churn-pipeline-every-2-min` -> **200**

Response body:
```json
{
  "id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
  "created": "2026-12-02T14:59:43.146779Z",
  "updated": "2026-12-02T14:59:43.143494Z",
  "name": "churn-pipeline-every-2-min",
  "version": "839115914af4dc4b216d593dea78e8cb",
  "description": "Runs pre-processing + EDA every 2 minutes",
  "flow_id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
  "paused": false,
  "schedules": [
    {
      "id": "20d9bac6-8ba0-4209-85a3-4544e8b1cb93",
      "created": "2026-12-02T14:59:43.167063Z",
      "updated": "2026-12-02T14:59:43.167070Z",
      "deployment_id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
      "schedule": {
        "interval": 120.0,
        "anchor_date": "2026-12-02T14:59:43.007783Z",
        "timezone": "UTC"
      },
      "active": true,
      "max_scheduled_runs": null,
      "parameters": {},
      "slug": null
    }
  ],
  "concurrency_limit": null,
  "global_concurrency_limit": null,
  "concurrency_options": null,
  "job_variables": {},
  "parameters": {
    "refresh_data": false,
    "imputation_strategy": "median",
    "normalization_method": "minmax"
  },
  "tags": [
    "dataops",
    "churn",
    "assignment"
  ],
  "labels": {
    "prefect.flow.id": "1890bbd7-c011-45b9-8e1d-23ef19b47242"
  },
  "work_queue_name": null,
  "work_queue_id": null,
  "last_polled": "2026-12-02T15:01:18.202643Z",
  "parameter_openapi_schema": {
    "title": "Parameters",
    "type": "object",
    "properties": {
      "refresh_data": {
        "default": false,
        "position": 0,
... (truncated)
```

### 5. Read deployment schedules

`GET {PREFECT_API_URL}/deployments/982845de-7ae1-4a83-b6be-3a1538c60bdb/schedules` -> **200**

Response body:
```json
[
  {
    "id": "20d9bac6-8ba0-4209-85a3-4544e8b1cb93",
    "created": "2026-12-02T14:59:43.167063Z",
    "updated": "2026-12-02T14:59:43.167070Z",
    "deployment_id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
    "schedule": {
      "interval": 120.0,
      "anchor_date": "2026-12-02T14:59:43.007783Z",
      "timezone": "UTC"
    },
    "active": true,
    "max_scheduled_runs": null,
    "parameters": {},
    "slug": null
  }
]
```

### 6. List recent flow runs

`POST {PREFECT_API_URL}/flow_runs/filter` -> **200**

Request body:
```json
{
  "limit": 3,
  "sort": "EXPECTED_START_TIME_DESC"
}
```
Response body:
```json
[
  {
    "id": "01a23744-d57d-702d-82e0-9dc58a337556",
    "created": "2026-12-02T14:59:47.712811Z",
    "updated": "2026-12-02T14:59:47.725000Z",
    "name": "amethyst-toucanet",
    "flow_id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
    "state_id": "01a23744-d57d-73d7-a498-fdf5ebac60a9",
    "deployment_id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
    "deployment_version": "839115914af4dc4b216d593dea78e8cb",
    "work_queue_id": null,
    "work_queue_name": null,
    "flow_version": null,
    "parameters": {
      "refresh_data": false,
      "imputation_strategy": "median",
      "normalization_method": "minmax"
    },
    "idempotency_key": "scheduled 982845de-7ae1-4a83-b6be-3a1538c60bdb 20d9bac6-8ba0-4209-85a3-4544e8b1cb93 2026-12-02 16:01:43.007783+00:00",
    "context": {},
    "empirical_policy": {
      "max_retries": 0,
      "retry_delay_seconds": 0.0,
      "retries": null,
      "retry_delay": null,
      "pause_keys": [],
      "resuming": false,
      "retry_type": null
    },
    "tags": [
      "auto-scheduled",
      "dataops",
      "churn",
      "assignment"
    ],
    "labels": {
      "prefect.flow.id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
      "prefect.deployment.id": "982845de-7ae1-4a83-b6be-3a1538c60bdb"
    },
    "parent_task_run_id": null,
    "state_type": "SCHEDULED",
    "state_name": "Scheduled",
    "run_count": 0,
    "expected_start_time": "2026-12-02T16:01:43.007783Z",
    "next_scheduled_start_time": "2026-12-02T16:01:43.007783Z",
  
... (truncated)
```

### 7. Count completed flow runs

`POST {PREFECT_API_URL}/flow_runs/count` -> **200**

Request body:
```json
{
  "flow_runs": {
    "state": {
      "type": {
        "any_": [
          "COMPLETED"
        ]
      }
    }
  }
}
```
Response body:
```json
10
```

### 8. List work pools

`POST {PREFECT_API_URL}/work_pools/filter` -> **200**

Request body:
```json
{
  "limit": 5
}
```
Response body:
```json
[]
```

### 9. List artifacts

`POST {PREFECT_API_URL}/artifacts/filter` -> **200**

Request body:
```json
{
  "limit": 3
}
```
Response body:
```json
[
  {
    "id": "f9a9781b-a187-4d27-990e-6ee5f2249c90",
    "created": "2026-12-02T14:58:37.958709Z",
    "updated": "2026-12-02T14:58:37.958709Z",
    "key": "numeric-correlations",
    "type": "table",
    "description": "Pearson correlation coefficients",
    "data": "[{\"index\": \"tenure\", \"tenure\": 1.0, \"MonthlyCharges\": 0.2479, \"TotalCharges\": 0.8255, \"SeniorCitizen\": 0.0166, \"Churn_flag\": -0.3522}, {\"index\": \"MonthlyCharges\", \"tenure\": 0.2479, \"MonthlyCharges\": 1.0, \"TotalCharges\": 0.6509, \"SeniorCitizen\": 0.2202, \"Churn_flag\": 0.1934}, {\"index\": \"TotalCharges\", \"tenure\": 0.8255, \"MonthlyCharges\": 0.6509, \"TotalCharges\": 1.0, \"SeniorCitizen\": 0.1027, \"Churn_flag\": -0.199}, {\"index\": \"SeniorCitizen\", \"tenure\": 0.0166, \"MonthlyCharges\": 0.2202, \"TotalCharges\": 0.1027, \"SeniorCitizen\": 1.0, \"Churn_flag\": 0.1509}, {\"index\": \"Churn_flag\", \"tenure\": -0.3522, \"MonthlyCharges\": 0.1934, \"TotalCharges\": -0.199, \"SeniorCitizen\": 0.1509, \"Churn_flag\": 1.0}]",
    "metadata_": null,
    "flow_run_id": "4f389de2-7e6e-4e15-bcfa-081498294d84",
    "task_run_id": "01a23743-c4ef-748d-bcbf-665cd765a1a2"
  },
  {
    "id": "f52bf792-8af7-4b69-9eac-e0782c235650",
    "created": "2026-12-02T15:00:47.808360Z",
    "updated": "2026-12-02T15:00:47.808360Z",
    "key": "summary-statistics",
    "type": "table",
    "description": "Summary statistics of numeric columns",
    "data": "[{\"index\": \"SeniorCitizen\", \"count\": 70
... (truncated)
```

### 10. List logs

`POST {PREFECT_API_URL}/logs/filter` -> **200**

Request body:
```json
{
  "limit": 3,
  "sort": "TIMESTAMP_DESC"
}
```
Response body:
```json
[
  {
    "id": "01a23745-daac-7206-a706-a1d27207292e",
    "created": "2026-12-02T15:00:54.575104Z",
    "updated": "2026-12-02T15:00:54.575106Z",
    "name": "prefect.flow_runs",
    "level": 20,
    "message": "Finished in state Completed()",
    "timestamp": "2026-12-02T15:00:54.552274Z",
    "flow_run_id": "c55d7ded-f4c6-4651-967b-6acf9e763994",
    "task_run_id": null
  },
  {
    "id": "01a23745-daac-7673-81e6-4b348e75067a",
    "created": "2026-12-02T15:00:54.575101Z",
    "updated": "2026-12-02T15:00:54.575103Z",
    "name": "prefect.flow_runs",
    "level": 20,
    "message": "Pipeline finished successfully in 6.66s",
    "timestamp": "2026-12-02T15:00:53.980470Z",
    "flow_run_id": "c55d7ded-f4c6-4651-967b-6acf9e763994",
    "task_run_id": null
  },
  "... 1 more items"
]
```

### 11. Trigger flow run from deployment

`POST {PREFECT_API_URL}/deployments/982845de-7ae1-4a83-b6be-3a1538c60bdb/create_flow_run` -> **201**

Request body:
```json
{
  "tags": [
    "api-test"
  ]
}
```
Response body:
```json
{
  "id": "b3b3b627-70ec-40f6-acc2-acaba091b8a0",
  "created": "2026-12-02T15:01:24.734712Z",
  "updated": "2026-12-02T15:01:24.742000Z",
  "name": "ancient-koala",
  "flow_id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
  "state_id": "01a23746-507e-76dc-90d0-51de59caf330",
  "deployment_id": "982845de-7ae1-4a83-b6be-3a1538c60bdb",
  "deployment_version": "839115914af4dc4b216d593dea78e8cb",
  "work_queue_id": null,
  "work_queue_name": null,
  "flow_version": null,
  "parameters": {
    "refresh_data": false,
    "imputation_strategy": "median",
    "normalization_method": "minmax"
  },
  "idempotency_key": null,
  "context": {},
  "empirical_policy": {
    "max_retries": 0,
    "retry_delay_seconds": 0.0,
    "retries": null,
    "retry_delay": null,
    "pause_keys": [],
    "resuming": false,
    "retry_type": null
  },
  "tags": [
    "dataops",
    "churn",
    "api-test",
    "assignment"
  ],
  "labels": {
    "prefect.flow.id": "1890bbd7-c011-45b9-8e1d-23ef19b47242",
    "prefect.deployment.id": "982845de-7ae1-4a83-b6be-3a1538c60bdb"
  },
  "parent_task_run_id": null,
  "state_type": "SCHEDULED",
  "state_name": "Scheduled",
  "run_count": 0,
  "expected_start_time": "2026-12-02T15:01:24.734603Z",
  "next_scheduled_start_time": "2026-12-02T15:01:24.734603Z",
  "start_time": null,
  "end_time": null,
  "total_run_time": 0.0,
  "estimated_run_time": 0.0,
  "estimated_start_time_delta": 0.010437,
  "auto_scheduled": false,
  "infrastructure_document_id": null,
  "infrastruc
... (truncated)
```

### 12. Read non-existent flow (negative)

`GET {PREFECT_API_URL}/flows/6955ebdb-bb73-4540-91b3-b56454369682` -> **404**

Response body:
```json
{
  "detail": "Flow not found"
}
```

### 13. Invalid request body (negative)

`POST {PREFECT_API_URL}/flow_runs/filter` -> **422**

Request body:
```json
{
  "limit": "abc"
}
```
Response body:
```json
{
  "exception_message": "Invalid request received.",
  "exception_detail": [
    {
      "type": "int_parsing",
      "loc": [
        "body",
        "limit"
      ],
      "msg": "Input should be a valid integer, unable to parse string as an integer",
      "input": "abc"
    }
  ],
  "request_body": {
    "limit": "abc"
  }
}
```
