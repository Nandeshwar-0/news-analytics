import hashlib
import time
import feedparser
from datetime import datetime, timezone

def generate_article_id(url: str) -> str:
    """Generate a deterministic ID based on the article URL."""
    if not url:
        return "unknown"
    return hashlib.md5(url.encode('utf-8')).hexdigest()

def fetch_and_normalize_feed(source_config: dict) -> list:
    """
    Fetches an RSS feed and normalizes its entries into a standard dictionary.
    """
    url = source_config.get('url')
    source_name = source_config.get('name')
    category = source_config.get('category', 'general')
    language = source_config.get('language', 'en')
    
    print(f"Fetching feed: {source_name} from {url}")
    
    # feedparser does the heavy lifting of downloading and parsing the XML
    feed = feedparser.parse(url)
    
    articles = []
    
    # Optional: Handle feed-level errors (e.g. 404, bad XML)
    if getattr(feed, 'bozo', 0) == 1 and not feed.entries:
        print(f"Warning: Failed to parse feed {source_name}")
        return articles

    for entry in feed.entries:
        # 1. Extract core fields safely
        article_url = entry.get('link', '')
        title = entry.get('title', 'No Title')
        description = entry.get('description', '')
        author = entry.get('author', 'Unknown')
        
        # 2. Parse the published date
        # feedparser standardizes dates into a struct_time object called `published_parsed`
        published_parsed = entry.get('published_parsed')
        if published_parsed:
            # Convert struct_time to a standard ISO-8601 string in UTC
            dt = datetime.fromtimestamp(time.mktime(published_parsed), tz=timezone.utc)
            published_at = dt.isoformat()
        else:
            published_at = datetime.now(timezone.utc).isoformat()
            
        # 3. Generate deterministic ID
        article_id = generate_article_id(article_url)
        
        # 4. Construct normalized payload
        article = {
            "article_id": article_id,
            "source": source_name,
            "title": title,
            "description": description,
            "url": article_url,
            "author": author,
            "published_at": published_at,
            "category": category,
            "language": language,
            # We record WHEN we saw this event (processing time) vs when it was published (event time)
            "ingested_at": datetime.now(timezone.utc).isoformat()
        }
        
        articles.append(article)
        
    print(f"Parsed {len(articles)} articles from {source_name}")
    return articles
