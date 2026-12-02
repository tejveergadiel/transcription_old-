# Wave Infra Call Insights

Flask application for processing call recordings referenced by JSON files in IBM Cloud Object Storage (COS). It transcribes and analyzes calls with Assisto and IBM watsonx, can enrich results with Presto data, and pushes processed call details to Salesforce.

## Features

- Browse recent call metadata in a COS bucket and process a selected recording.
- Generate a transcript, speaker-separated transcript, call insights, sentiment, call rating, and action items.
- Enrich the analysis with lead, opportunity, or task data from Presto when configured.
- Push processed results to Salesforce and avoid pushing records already present there.
- Run batch processing with pause, resume, cancel, and status endpoints.
- Download generated JSON output.

## Requirements

- Python 3.11 (the Dockerfile uses Python 3.11).
- Access credentials and endpoints for the external services used by the workflows.
- Network access to IBM COS, Assisto, IBM watsonx, and Salesforce. Presto access is needed only for report enrichment.

## Local setup

Create and activate a virtual environment, then install the dependencies:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

On macOS or Linux, activate the environment with `source .venv/bin/activate`.

Create a `.env` file in the project root. The application loads it with `python-dotenv`.

```dotenv
COS_API_KEY=your-cos-api-key
COS_SERVICE_INSTANCE_ID=your-cos-service-instance-id
COS_ENDPOINT=https://s3.<region>.cloud-object-storage.appdomain.cloud
COS_BUCKET=your-cos-bucket

ASSISTO_API_URL=https://your-assisto-endpoint
ASSISTO_API_TOKEN=your-assisto-token

WATSONX_API_KEY=your-watsonx-api-key
WATSONX_URL=https://your-watsonx-endpoint
WATSONX_PROJECT_ID=your-project-id
WATSONX_MODEL_ID=your-model-id
WATSONX_AUTH_URL=https://iam.cloud.ibm.com/identity/token

SALESFORCE_CLIENT_ID=your-client-id
SALESFORCE_CLIENT_SECRET=your-client-secret
SALESFORCE_USERNAME=your-salesforce-username
SALESFORCE_PASSWORD=your-salesforce-password
SALESFORCE_TOKEN_URL=your-salesforce-token-endpoint
SALESFORCE_API_URL=your-salesforce-api-endpoint
```

The application logs a warning for each missing integration variable but does not stop at startup; workflows that depend on an unconfigured service will not work. Keep `.env` and all credentials out of source control.

Optional settings include:

| Variable | Default | Purpose |
| --- | --- | --- |
| `ASSISTO_LANGUAGE` | `hi` | Transcription language. |
| `ASSISTO_WORKFLOW_NAME` | `diarized_transcription` | Assisto workflow name. |
| `COS_LOOKBACK_HOURS` | `24` | COS file lookback window. |
| `AUDIO_SEARCH_BUCKETS` | empty | Comma-separated COS buckets to search for audio. |
| `AUDIO_SEARCH_PREFIXES` | empty | Comma-separated COS prefixes to search. |
| `PROXY_HOST` | empty | HTTP/HTTPS proxy URL for outbound requests. |
| `VERIFY_SSL_CERTIFICATES` | `true` | Enable certificate verification for supported requests. |
| `PRESTO_HOSTNAME`, `PRESTO_PORT`, `PRESTO_USERNAME` | unset | Presto connection settings. |
| `PRESTO_PASSWORD` | unset | Optional Presto password. |
| `PRESTO_USE_SSL` | `false` | Use HTTPS for Presto. |
| `LEAD_CATALOG`, `LEAD_SCHEMA`, `LEAD_TABLE` | unset | Lead report table. |
| `OPPORTUNITY_CATALOG`, `OPPORTUNITY_SCHEMA`, `OPPORTUNITY_TABLE` | unset | Opportunity report table. |
| `TASK_CATALOG`, `TASK_SCHEMA`, `TASK_TABLE` | unset | Task report table. |
| `WATSONX_MAX_WORKERS` | `1` | Maximum concurrent watsonx workers. |
| `BATCH_PUSH_LIMIT` | `400` | Maximum records pushed in a batch. |

Start the development server:

```powershell
python app.py
```

Open [http://localhost:8002](http://localhost:8002). The application writes `app.log`, generated files under `temp/`, and batch progress to `batch_state.json` in the project directory.

## Usage

1. Open the dashboard and select a JSON record from the COS list.
2. Submit it to process the associated audio and display the analysis.
3. Download the generated JSON or push the processed record to Salesforce.
4. Use the batch endpoints below to process records in bulk.

Input JSON records are expected to include an audio URL (`AudioFile`) and may include call duration, monitor UCID, and Salesforce lead or opportunity identifiers. Calls of 15 seconds or less are not sent for audio analysis or Salesforce push.

## HTTP endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET`, `POST` | `/` | Dashboard; POST processes the selected COS record. |
| `POST` | `/api_process` | Process one record. JSON body: `{"file_key":"path/to/record.json"}`. |
| `POST` | `/api_process_and_push` | Process one record and attempt a Salesforce push. Uses the same JSON body. |
| `GET` | `/download_json` | Download the current session's generated JSON. |
| `GET` | `/process_all` | Start batch processing. |
| `GET` | `/pause_process` | Request a batch pause. |
| `GET` | `/resume_process` | Resume a saved batch. |
| `GET` | `/cancel_process` | Request batch cancellation. |
| `GET` | `/status` | Read batch processing status. |

Additional `/debug/*` routes are defined in `app.py` for operational diagnostics.

## Running with Gunicorn

The included Gunicorn configuration can run the Flask app with:

```powershell
python -m gunicorn --config gunicorn_config.py --bind 0.0.0.0:8002 app:app
```

## Container deployment status

The current `Dockerfile` is not aligned with this workspace: it copies and runs `main.py`, but the application entry point here is `app.py`. Update the Dockerfile to copy `app.py` and run `app:app` before building or deploying the image. Do not use the existing Dockerfile as-is.

## Security

- Treat `.env`, logs, COS metadata, and generated files as sensitive.
- Do not disable TLS certificate verification in production.

## Project files

- `app.py`: Flask application, integrations, and API routes.
- `templates/index.html`: Dashboard template.
- `requirements.txt`: Python dependencies.
- `gunicorn_config.py`: Gunicorn worker and timeout settings.
- `Dockerfile`: Container configuration; currently references the wrong application module.
- `temp/`: Generated and temporary JSON files.
- `batch_state.json`: Persisted batch-processing state.