import sqlite3
import requests
import time
from datetime import datetime, timedelta, timezone
import logging
import os

# --- Configuration ---
DB_FILE = "wsb.sqlite"
SUBREDDIT = "wallstreetbets"
YEARS_TO_SCRAPE = 3
EARLIEST_DATE = "2022-09-28" # Optional: Earliest date, format YYYY-MM-DD. Overrides YEARS_TO_SCRAPE.
POST_CHUNK_SIZE = 100  # Max 100 for post search
COMMENT_CHUNK_SIZE = 100 # Fetch more to get top 10 by score
BASE_URL = "https://arctic-shift.photon-reddit.com/api"
# Set to True to scrape from the last scraped post, False to start from YEARS_TO_SCRAPE ago
RESUME_SCRAPING = True
SEARCH_TERMS = ["tesla", "TSLA"] # Terms to search for in post title and body
SCRAPE_WINDOW_DAYS = 2 # Number of days to scrape in each API request to avoid timeouts
RESTART_DELAY_MINUTES = 5 # Minutes to wait before restarting after a persistent failure

# --- Logging Setup ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- Database Setup ---
def setup_database():
    """Initializes the database and creates tables if they don't exist."""
    with sqlite3.connect(DB_FILE) as conn:
        cursor = conn.cursor()

        # Create posts table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS posts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                platform TEXT DEFAULT 'reddit',
                platform_post_id TEXT UNIQUE,
                title TEXT,
                body TEXT,
                author TEXT,
                subreddit_channel TEXT,
                created_utc TIMESTAMP,
                score_likes INTEGER,
                upvote_ratio REAL,
                num_comments INTEGER,
                url TEXT,
                collected_at TIMESTAMP,
                media TEXT
            )
        ''')

        # Create comments table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS comments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                post_id INTEGER,
                platform_comment_id TEXT UNIQUE,
                body TEXT,
                author TEXT,
                created_utc TIMESTAMP,
                score_likes INTEGER,
                collected_at TIMESTAMP,
                media TEXT,
                FOREIGN KEY (post_id) REFERENCES posts(id)
            )
        ''')

        # Indexes for faster lookups
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_platform_post_id ON posts (platform_post_id)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_created_utc ON posts (created_utc)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_platform_comment_id ON comments (platform_comment_id)')

        # Create failed_ranges table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS failed_ranges (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                start_utc TIMESTAMP,
                end_utc TIMESTAMP,
                reason TEXT,
                created_at TIMESTAMP
            )
        ''')

        conn.commit()
    logging.info(f"Database '{DB_FILE}' initialized successfully.")

def get_start_timestamp():
    """Determines the start timestamp for scraping."""
    if RESUME_SCRAPING:
        try:
            with sqlite3.connect(DB_FILE) as conn:
                cursor = conn.cursor()
                cursor.execute('SELECT MAX(created_utc) FROM posts')
                result = cursor.fetchone()[0]
                if result:
                    last_timestamp = datetime.fromisoformat(result).timestamp()
                    logging.info(f"Resuming scraping from last post at {datetime.fromtimestamp(last_timestamp, timezone.utc)}")
                    return int(last_timestamp)
        except (sqlite3.OperationalError, TypeError):
            # Table might not exist or no posts yet
            pass

    if EARLIEST_DATE:
        start_date = datetime.strptime(EARLIEST_DATE, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        logging.info(f"Starting fresh scrape from earliest date: {start_date}")
    else:
        start_date = datetime.now(timezone.utc) - timedelta(days=YEARS_TO_SCRAPE * 365)
        logging.info(f"Starting fresh scrape from {start_date}")
        
    return int(start_date.timestamp())

def make_request(endpoint, params, max_retries=5, initial_backoff=15):
    """
    Makes a request to the API, handles errors and rate limits with retries.
    Retries indefinitely for 429 rate limits, but with a max for timeouts
    and other request exceptions.
    """
    backoff_time = initial_backoff
    retries = 0
    while retries < max_retries:
        try:
            response = requests.get(f"{BASE_URL}{endpoint}", params=params)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as e:
            # Handle 429 rate limit - wait and retry, doesn't count towards max_retries
            if e.response.status_code == 429:
                reset_time = int(e.response.headers.get('X-RateLimit-Reset', 15))
                logging.warning(f"Rate limited (429). Waiting for {reset_time} seconds. Retrying...")
                time.sleep(reset_time)
                continue # Retry without incrementing retries

            # Handle specific 422 timeout error
            if e.response.status_code == 422:
                try:
                    error_data = e.response.json()
                    if error_data.get("error") and "Timeout" in error_data["error"]:
                        retries += 1
                        logging.warning(f"Query timed out (422). Retrying in {backoff_time} seconds... (Attempt {retries}/{max_retries})")
                        time.sleep(backoff_time)
                        backoff_time = min(backoff_time * 2, 300)
                        continue
                except requests.exceptions.JSONDecodeError:
                    pass # Not the JSON error we are looking for
            
            logging.error(f"HTTP Error: {e.response.status_code} for URL {e.response.url}")
            return None # Stop on other HTTP errors

        except requests.exceptions.RequestException as e:
            retries += 1
            logging.error(f"Request failed: {e}. Retrying in {backoff_time} seconds... (Attempt {retries}/{max_retries})")
            time.sleep(backoff_time)
            backoff_time = min(backoff_time * 2, 300)

    logging.error(f"Request failed after {max_retries} retries for {endpoint} with params {params}")
    return None

def save_post(conn, post):
    """Saves a single post to the database."""
    cursor = conn.cursor()
    # Check if post already exists
    cursor.execute('SELECT id FROM posts WHERE platform_post_id = ?', (post.get('id'),))
    if cursor.fetchone():
        return None # Post already exists

    collected_at = datetime.now(timezone.utc)
    created_utc = datetime.fromtimestamp(post.get('created_utc'), timezone.utc)

    media_url = post.get('url', '')
    if not (media_url.endswith(('.jpg', '.jpeg', '.png', '.gif'))):
         media_url = None

    try:
        cursor.execute('''
            INSERT INTO posts (platform_post_id, title, body, author, subreddit_channel, 
                               created_utc, score_likes, upvote_ratio, num_comments, url, 
                               collected_at, media)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            post.get('id'), post.get('title'), post.get('selftext'), post.get('author'),
            post.get('subreddit'), created_utc.isoformat(), post.get('score'),
            post.get('upvote_ratio'), post.get('num_comments'), post.get('url'),
            collected_at.isoformat(), media_url
        ))
        return cursor.lastrowid
    except sqlite3.IntegrityError:
        return None # Should be caught by the check above, but as a safeguard.
    except Exception as e:
        logging.error(f"Error saving post {post.get('id')}: {e}")
        return None


def save_comment(conn, comment, post_db_id):
    """Saves a single comment to the database."""
    cursor = conn.cursor()
    # Check if comment already exists
    cursor.execute('SELECT id FROM comments WHERE platform_comment_id = ?', (comment.get('id'),))
    if cursor.fetchone():
        return False

    collected_at = datetime.now(timezone.utc)
    created_utc = datetime.fromtimestamp(comment.get('created_utc'), timezone.utc)
    
    try:
        cursor.execute('''
            INSERT INTO comments (post_id, platform_comment_id, body, author, created_utc, 
                                  score_likes, collected_at, media)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            post_db_id, comment.get('id'), comment.get('body'), comment.get('author'),
            created_utc.isoformat(), comment.get('score'), collected_at.isoformat(), None # Media for comments not handled
        ))
        return True
    except sqlite3.IntegrityError:
        return False # Safeguard.
    except Exception as e:
        logging.error(f"Error saving comment {comment.get('id')} for post {post_db_id}: {e}")
        return False


def save_failed_range(conn, start_utc, end_utc, reason=None):
    """Saves a failed time range to the database."""
    cursor = conn.cursor()
    created_at = datetime.now(timezone.utc)
    try:
        cursor.execute('''
            INSERT INTO failed_ranges (start_utc, end_utc, reason, created_at)
            VALUES (?, ?, ?, ?)
        ''', (start_utc.isoformat(), end_utc.isoformat(), reason, created_at.isoformat()))
        conn.commit()
        logging.info(f"Saved failed time range from {start_utc} to {end_utc} to the database.")
        return True
    except Exception as e:
        logging.error(f"Error saving failed time range: {e}")
        return False


def scrape_posts_and_comments():
    """Main function to scrape posts and their top comments."""
    start_timestamp = get_start_timestamp()
    end_timestamp = int(datetime.now(timezone.utc).timestamp())

    search_query = " OR ".join(SEARCH_TERMS) if SEARCH_TERMS else None
    current_window_start = start_timestamp

    with sqlite3.connect(DB_FILE) as conn:
        while current_window_start < end_timestamp:
            # Define the time window for this batch
            window_end = current_window_start + timedelta(days=SCRAPE_WINDOW_DAYS).total_seconds()
            if window_end > end_timestamp:
                window_end = end_timestamp
            
            start_dt = datetime.fromtimestamp(current_window_start, timezone.utc)
            end_dt = datetime.fromtimestamp(window_end, timezone.utc)

            log_message = f"Fetching posts from {start_dt} to {end_dt}"
            if search_query:
                log_message += f" matching '{search_query}'"
            logging.info(log_message)

            # Paginate within the current time window
            last_post_timestamp = current_window_start
            while True:
                post_params = {
                    'subreddit': SUBREDDIT,
                    'after': int(last_post_timestamp),
                    'before': int(window_end),
                    'limit': POST_CHUNK_SIZE,
                    'sort': 'asc'
                }
                if search_query:
                    post_params['query'] = search_query
                
                post_data = make_request('/posts/search', post_params)
                
                if post_data is None:
                    logging.error("Stopping scrape due to persistent API errors. Will restart.")
                    reason = f"Failed to fetch posts for query: {search_query}"
                    save_failed_range(conn, start_dt, end_dt, reason)
                    raise IOError("Persistent API error; scraper will restart.")

                if not post_data or not post_data.get('data'):
                    break # No more posts in this window

                posts = post_data['data']
                for post in posts:
                    post_db_id = save_post(conn, post)
                    if post_db_id:
                        logging.info(f"Saved post '{post.get('title')}' ({post.get('id')})")
                        
                        comment_params = {
                            'link_id': post['id'],
                            'limit': COMMENT_CHUNK_SIZE,
                        }
                        comment_data = make_request('/comments/search', comment_params)
                        
                        if comment_data and comment_data.get('data'):
                            comments = comment_data['data']
                            top_comments = sorted(comments, key=lambda c: c.get('score', 0), reverse=True)[:10]
                            
                            comments_saved = 0
                            for comment in top_comments:
                               if save_comment(conn, comment, post_db_id):
                                   comments_saved += 1
                            logging.info(f"Saved {comments_saved} new comments for post {post.get('id')}")
    
                    conn.commit()

                if not posts:
                    break
                last_post_timestamp = posts[-1]['created_utc']
                time.sleep(1) # Respectful delay between paginated requests

            # Move to the next time window
            current_window_start = window_end
    
    logging.info("Scraping has caught up to the current time.")


if __name__ == '__main__':
    setup_database()
    while True:
        try:
            scrape_posts_and_comments()
            # If the function completes without error, we are done.
            break
        except Exception as e:
            logging.error(f"Scraper stopped unexpectedly: {e}")
        
        logging.info(f"Restarting scraper in {RESTART_DELAY_MINUTES} minutes...")
        time.sleep(RESTART_DELAY_MINUTES * 60)
