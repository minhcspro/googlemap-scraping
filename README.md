# Googlemap

## Overview
Scrapy crawler for extracting Google Maps place details, reviews, ratings, and extended location data.

## Key Features
- **Elasticsearch Indexing**: Tracks crawl timestamps and indexes metadata.
- **Kafka Integration**: Consumes input tasks and publishes extracted data/logs to Kafka topics.
- **Proxy Support**: Routes requests through configurable HTTP/4G proxies.
- **Redis Caching**: Deduplicates URLs and caches crawl state.

## Spiders
| Spider Name | Target Domains |
| --- | --- |
| `maps_reviews` | Configurable |
| `maps_reviews_extend` | Configurable |

## Project Structure
```text
googlemap/
├── .gitignore
├── README.md
├── requirements.txt
├── scrapy.cfg
├── scrapy_googlemaps/
```

## Setup & Usage
1. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Run a spider:
   ```bash
   scrapy crawl maps_reviews
   ```


## Output Sample
```json
{
  "image_review": "<image_review>"
}
```

## Security Note
All sensitive credentials, internal IPs, SSL certificates, and browser session profiles have been removed from this repository. Use `.env.example` and `settings.py` placeholders to configure your local environment.
