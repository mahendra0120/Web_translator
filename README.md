# Web Translator

An AI translator REST API and web app built with **FastAPI**, **Server-Sent Events (SSE)**, **SQLAlchemy**, and an **OpenAI-compatible streaming API** (`gemma-4-31b-it` via Requesty) that translates text into any language—real or fictional.

> **Repository:** [mahendra0120/Web_translator](https://github.com/mahendra0120/Web_translator)

## Features

* **Multi-language streaming translation** — Submit source text and a comma-separated list of target languages to translate them concurrently (concurrency capped at 2 via `asyncio.Semaphore(2)`).

* **Real-time SSE updates** — Streams `status`, `language_start`, `token`, `translation`, `language_error`, `completed`, `stream_error`, and `keepalive` events to the browser as tokens arrive.

* **Persistent request & result storage** — Stores translation jobs and results with SQLAlchemy (`PostgreSQL` or `SQLite`) using per-row UTC timestamps (`lambda: datetime.now(UTC)` / `utc_now` callable), with async DB writes (`retry_save`, `update_request`) offloaded via `asyncio.to_thread(...)` so SSE streams stay non-blocking.

* **Bootstrap 5 web UI** — Includes form submission (`index.html`), live streaming progress (`pending.html`), and final results/error views (`results.html`).

* **Automatic cleanup & retries** — Retries transient OpenAI API errors with exponential backoff (up to 4 attempts) and prunes records older than 1 hour.

## Project Structure

```text
Web_translator/
├── app/
│   ├── templates/
│   │   ├── index.html       # Submission form (POST /translate)
│   │   ├── pending.html     # Live SSE streaming progress view
│   │   └── results.html     # Final translations & error cards
│   ├── __init__.py
│   ├── database.py          # SQLAlchemy engine, SessionLocal, Base, get_db()
│   ├── events.py            # In-memory TranslationEventBus (asyncio.Queue)
│   ├── main.py              # FastAPI app, CORS, routes, SSE endpoint
│   ├── models.py            # SQLAlchemy ORM models
│   ├── schemas.py           # Pydantic request schema
│   └── utils.py             # Async OpenAI streaming client, workers, cleanup
├── src/
│   └── translation_service/
│       └── __init__.py      # Default uv entrypoint stub
├── .gitignore
├── .python-version          # Python 3.13
├── README.md
├── pyproject.toml           # Project metadata & dependencies
└── uv.lock
```

## Requirements

* **Python** `>= 3.13`

* [uv](https://www.google.com/search?q=https%3A%2F%2Fdocs.astral.sh%2Fuv%2F) (recommended) or `pip`

* A **PostgreSQL** or **SQLite** database URL

* A **Requesty** (or OpenAI-compatible) API key and base URL

### Key Dependencies (`pyproject.toml`)

| Package | Version Constraint |
| ----- | ----- |
| `asyncio` | `>=4.0.0` |
| `datetime` | `>=6.0` |
| `dotenv` | `>= 0.9.9` |
| `fastapi` | `>= 0.168.0` |
| `jinja2` | `>= 3.1.6` |
| `openai` | `>= 3.68.0` |
| `psycopg` | `>= 3.3.10` |
| `pydantic` | `>=2.14.4` |
| `sqlalchemy` | `>= 2.1.10` |
| `typing` | `>=3.10.0.0` |
| `uvicorn` | `>= 0.56.0` |


## Setup & Installation

1. **Clone the repository**

   ```bash
   git clone https://github.com/mahendra0120/Web_translator.git
   cd Web_translator
   ```

2. **Install dependencies**

   Using `uv`:

   ```bash
   uv sync
   ```

   Or with `pip` inside a Python 3.13+ virtual environment:

   ```bash
   pip install .
   ```

3. **Configure environment variables**

   Create a `.env` file in the project root (or inside `app/`). The application reads these exact variable names via `load_dotenv(override=True)`:

   ```env
   DATABASE_URL=postgresql+psycopg://user:password@localhost:5432/web_translator
   # Or for local testing with SQLite:
   # DATABASE_URL=sqlite:///./translations.db

   requesty_api=your_api_key_here
   requesty_base=https://router.requesty.ai/v1
   ```

   > **Note:** Replace `requesty_base` with your exact OpenAI-compatible endpoint URL if different. Do not leave `DATABASE_URL` unset—`create_engine(None)` will fail at startup.

## Running the App

Because `app/main.py` and `app/utils.py` use bare local imports (`import schemas`, `from database import ...`) and a relative template path (`Jinja2Templates(directory="templates")`), **start Uvicorn from inside the `app/` directory**:

```bash
cd app
uv run uvicorn main:app --reload
```

Or if using a standard activated virtual environment:

```bash
cd app
uvicorn main:app --reload
```

Once running, open:

```text
http://127.0.0.1:8000/
```

Visiting `/` automatically redirects to `/index`.

## API Endpoints

| Method | Path | Description |
| ----- | ----- | ----- |
| `GET` | `/` | Redirects to `/index` (`307 Temporary Redirect`). |
| `GET` | `/index` | Renders the translation submission form (`index.html`). |
| `POST` | `/translate` | Creates a translation job and starts background workers. |
| `GET` | `/translate/{request_id}/stream` | Server-Sent Events (`EventSourceResponse`) stream of live translation progress and tokens. |
| `GET` | `/translate/{request_id}` | Renders `pending.html` while `status == "in progress"`, or `results.html` when finished. |

### `POST /translate` Example

Request:

```bash
curl -X POST http://127.0.0.1:8000/translate \
  -H "Content-Type: application/json" \
  -d '{
    "text": "Hello, traveler! Welcome to our city.",
    "languages": "Spanish, Japanese, Elvish"
  }'
```

Response (`200 OK`):

```json
{
  "id": 1,
  "status": "in progress",
  "stream_url": "/translate/1/stream",
  "results_url": "/translate/1"
}
```

### SSE Events (`/translate/{request_id}/stream`)

The stream replays any existing saved results and emits these event types:

* `status` — Current request status update

* `language_start` — Translation started for a target language

* `token` — Character-level streamed delta chunk from the model

* `translation` — Completed translation for a language

* `language_error` — Error for an individual target language

* `completed` — All languages finished (`completed`, `partial`, or `failed`)

* `stream_error` — Stream-level failure

* `keepalive` — Periodic heartbeat during idle polling