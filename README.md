# Wsj

## Overview
Scrapy news crawler for extracting articles and metadata from The Wall Street Journal.

## Key Features
- **Elasticsearch Indexing**: Tracks crawl timestamps and indexes metadata.
- **Kafka Integration**: Consumes input tasks and publishes extracted data/logs to Kafka topics.
- **Proxy Support**: Routes requests through configurable HTTP/4G proxies.
- **Redis Caching**: Deduplicates URLs and caches crawl state.

## Spiders
| Spider Name | Target Domains |
| --- | --- |
| `barrons` | Configurable |
| `fix_barrons` | Configurable |
| `wsj_news` | Configurable |
| `test` | Configurable |
| `test_garena` | Configurable |
| `wsj_news` | Configurable |
| `wsj_fix` | Configurable |
| `wsj_news` | Configurable |
| `wsj_news` | Configurable |
| `wsj_v2` | Configurable |

## Project Structure
```text
wsj/
├── .gitignore
├── README.md
├── output.json
├── requirements.txt
├── scrapy.cfg
├── wsj_news/
```

## Environment Variables
Configure these variables in `.env` (see `.env.example`):
- `XENFORO_PASSWORD`
- `XENFORO_USERNAME`

## Setup & Usage
1. Copy `.env.example` to `.env` and fill in your credentials and endpoints.
2. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Run a spider:
   ```bash
   scrapy crawl barrons
   ```


## Output Sample
```json
{
  "id": "<id>",
  "width": "<width>",
  "height": "<height>"
}
```

## Security Note
All sensitive credentials, internal IPs, SSL certificates, and browser session profiles have been removed from this repository. Use `.env.example` and `settings.py` placeholders to configure your local environment.
