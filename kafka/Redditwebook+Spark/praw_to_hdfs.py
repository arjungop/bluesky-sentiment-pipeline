"""
Reddit to HDFS Fetcher
Continuously fetches posts and comments from Reddit and writes them to HDFS in real-time.
"""
import os
import time
import threading
import logging
import praw
from datetime import datetime
from hdfs import InsecureClient

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s"
)

# Initialize Reddit instance
reddit = praw.Reddit(
    client_id=os.getenv("REDDIT_CLIENT_ID"),
    client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
    user_agent=os.getenv("REDDIT_USER_AGENT")
)

# Configuration
subreddit_name = os.getenv("SUBREDDIT", "all")
subreddit = reddit.subreddit(subreddit_name)

# HDFS Configuration
HDFS_URL = os.getenv("HDFS_URL", "http://localhost:9870")
HDFS_RAW_PATH = os.getenv("HDFS_RAW_PATH", "/user/reddit/raw/")
HDFS_FILE = os.path.join(HDFS_RAW_PATH, "reddit_data.txt")

# Local buffer configuration
BUFFER_SIZE = 100  # Number of records before flushing to HDFS

# Fixed fetch duration (in seconds)
FETCH_DURATION = 30


class HDFSWriter:
    """Handles writing to HDFS using buffer swapping and background flushing."""

    def __init__(self, hdfs_url, hdfs_file):
        self.client = InsecureClient(hdfs_url)
        self.hdfs_file = hdfs_file
        self.active_buffer = []
        self.buffer_lock = threading.Lock()
        self.flush_queue = []
        self.flush_lock = threading.Lock()
        self.stop_flush_thread = threading.Event()
        self.flush_thread = threading.Thread(target=self._flush_worker, daemon=True)
        self._ensure_hdfs_directory()
        self._ensure_hdfs_file()
        self.flush_thread.start()
        logging.info("✅ HDFSWriter initialized")

    def _ensure_hdfs_directory(self):
        """Create HDFS directory if it doesn't exist."""
        try:
            self.client.makedirs(HDFS_RAW_PATH, exist_ok=True)
            logging.info(f"✅ HDFS directory ensured: {HDFS_RAW_PATH}")
        except Exception as e:
            logging.error(f"❌ Failed to create HDFS directory: {e}")

    def _ensure_hdfs_file(self):
        """Create empty HDFS file if it doesn't exist."""
        try:
            if not self.client.status(self.hdfs_file, strict=False):
                self.client.write(self.hdfs_file, data="", overwrite=True)
                logging.info(f"✅ Created HDFS file: {self.hdfs_file}")
        except Exception as e:
            logging.error(f"❌ Failed to ensure HDFS file: {e}")

    def _flush_worker(self):
        """Background worker that flushes buffers from queue."""
        while not self.stop_flush_thread.is_set():
            buffer_to_flush = None
            with self.flush_lock:
                if self.flush_queue:
                    buffer_to_flush = self.flush_queue.pop(0)
            if buffer_to_flush:
                self._flush_to_hdfs(buffer_to_flush)
            else:
                time.sleep(0.1)

    def _flush_to_hdfs(self, buffer):
        """Append buffer to HDFS file."""
        if not buffer:
            return
        try:
            data = ''.join(buffer)
            self.client.write(self.hdfs_file, data=data, append=True)
            logging.info(f"✅ Flushed {len(buffer)} records to HDFS")
        except Exception as e:
            logging.error(f"❌ Error flushing to HDFS: {e}")

    def append_record(self, data_type, text, author, subreddit_name):
        """Add record to active buffer and trigger flush if needed."""
        timestamp = datetime.now().isoformat()
        clean_text = ' '.join(text.replace('\n', ' ').replace('\r', ' ').replace('\t', ' ').split())
        record = f"{timestamp}|{data_type}|{clean_text}|{author}|{subreddit_name}\n"

        should_flush = False
        with self.buffer_lock:
            self.active_buffer.append(record)
            if len(self.active_buffer) >= BUFFER_SIZE:
                should_flush = True

        if should_flush:
            self._swap_and_queue_buffer()

    def _swap_and_queue_buffer(self):
        old_buffer = None
        with self.buffer_lock:
            if self.active_buffer:
                old_buffer = self.active_buffer
                self.active_buffer = []
        if old_buffer:
            with self.flush_lock:
                self.flush_queue.append(old_buffer)
                logging.info(f"📦 Queued {len(old_buffer)} records for background flush")

    def force_flush(self):
        self._swap_and_queue_buffer()
        while True:
            with self.flush_lock:
                if not self.flush_queue:
                    break
            time.sleep(0.1)
        logging.info("✅ All buffers flushed")

    def shutdown(self):
        self.force_flush()
        self.stop_flush_thread.set()
        if self.flush_thread:
            self.flush_thread.join(timeout=5)
        logging.info("✅ HDFSWriter shutdown complete")


class FetchStats:
    """Thread-safe statistics tracker."""

    def __init__(self):
        self.lock = threading.Lock()
        self.posts = 0
        self.comments = 0
        self.start_time = time.time()

    def increment_posts(self):
        with self.lock:
            self.posts += 1

    def increment_comments(self):
        with self.lock:
            self.comments += 1

    def get_stats(self):
        with self.lock:
            elapsed = time.time() - self.start_time
            total = self.posts + self.comments
            rate = (total / elapsed * 60) if elapsed > 0 else 0
            return {
                'posts': self.posts,
                'comments': self.comments,
                'total': total,
                'elapsed': elapsed,
                'rate_per_min': rate
            }


def stats_reporter(stats, stop_event, interval=10):
    """Report statistics periodically."""
    while not stop_event.is_set():
        time.sleep(interval)
        if stop_event.is_set():
            break
        s = stats.get_stats()
        logging.info(
            f"📊 Stats: {s['total']} total ({s['posts']} posts, {s['comments']} comments) | "
            f"⏱️ {s['rate_per_min']:.1f} items/min"
        )


def main():
    logging.info("=" * 80)
    logging.info("Reddit to HDFS Data Pipeline")
    logging.info("=" * 80)
    logging.info(f"🚀 Fetching from: r/{subreddit_name}")
    logging.info(f"📁 HDFS path: {HDFS_FILE}")
    logging.info(f"💾 Buffer size: {BUFFER_SIZE} records")
    logging.info(f"⏱️  Fixed fetch duration: {FETCH_DURATION} seconds\n")

    # Initialize HDFS writer
    hdfs_writer = HDFSWriter(HDFS_URL, HDFS_FILE)

    stop_event = threading.Event()
    stats = FetchStats()

    # Set timer to stop after specified duration
    timer = threading.Timer(FETCH_DURATION, stop_event.set)
    timer.daemon = True
    timer.start()

    def submission_worker():
        """Fetch Reddit posts continuously."""
        try:
            for submission in subreddit.stream.submissions(skip_existing=True):
                if stop_event.is_set():
                    break
                try:
                    text = f"{submission.title} {submission.selftext}" if submission.selftext else submission.title
                    author = str(submission.author) if submission.author else "[deleted]"
                    sub_name = submission.subreddit.display_name
                    hdfs_writer.append_record("post", text, author, sub_name)
                    stats.increment_posts()
                    display_text = text[:80] + "..." if len(text) > 80 else text
                    logging.info(f"📝 POST: {display_text}")
                except Exception as e:
                    logging.error(f"❌ Error processing post: {e}")
        except Exception as e:
            logging.error(f"❌ Error in submission stream: {e}")
            stop_event.set()

    def comment_worker():
        """Fetch Reddit comments continuously."""
        try:
            for comment in subreddit.stream.comments(skip_existing=True):
                if stop_event.is_set():
                    break
                try:
                    text = comment.body
                    author = str(comment.author) if comment.author else "[deleted]"
                    sub_name = comment.subreddit.display_name
                    hdfs_writer.append_record("comment", text, author, sub_name)
                    stats.increment_comments()
                    display_text = text[:80] + "..." if len(text) > 80 else text
                    logging.info(f"💬 COMMENT: {display_text}")
                except Exception as e:
                    logging.error(f"❌ Error processing comment: {e}")
        except Exception as e:
            logging.error(f"❌ Error in comment stream: {e}")
            stop_event.set()

    # Start worker threads
    t_posts = threading.Thread(target=submission_worker, name="PostWorker", daemon=True)
    t_comments = threading.Thread(target=comment_worker, name="CommentWorker", daemon=True)
    t_stats = threading.Thread(target=stats_reporter, args=(stats, stop_event), name="StatsReporter", daemon=True)

    t_posts.start()
    t_comments.start()
    t_stats.start()

    # Wait for timer to expire or Ctrl+C
    try:
        stop_event.wait()
    except KeyboardInterrupt:
        logging.info("\n⏹️  Interrupted by user...")
        stop_event.set()
    finally:
        if timer.is_alive():
            timer.cancel()

    # Wait for threads to finish
    logging.info("⏳ Waiting for threads to finish...")
    t_posts.join(timeout=5)
    t_comments.join(timeout=5)
    t_stats.join(timeout=2)

    # Flush remaining buffer and shutdown writer
    logging.info("📤 Flushing remaining buffer to HDFS...")
    hdfs_writer.shutdown()

    # Final stats
    final_stats = stats.get_stats()
    logging.info("\n" + "=" * 80)
    logging.info("✅ Data Collection Completed!")
    logging.info(f"📊 Total items: {final_stats['total']} ({final_stats['posts']} posts, {final_stats['comments']} comments)")
    logging.info(f"⏱️  Runtime: {final_stats['elapsed']:.1f} seconds (target: {FETCH_DURATION}s)")
    logging.info(f"📈 Average rate: {final_stats['rate_per_min']:.1f} items/minute")
    logging.info(f"💾 Data stored in HDFS: {HDFS_FILE}")
    logging.info("=" * 80)


if __name__ == "__main__":
    main()
