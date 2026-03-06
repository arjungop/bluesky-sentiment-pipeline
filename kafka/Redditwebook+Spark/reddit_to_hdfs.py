"""
Reddit to HDFS Fetcher
Continuously fetches posts and comments from Reddit and writes them to HDFS in real-time.
"""
import os
import sys
import time
import threading
import logging
import praw
import subprocess
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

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
HDFS_HOST = os.getenv("HDFS_HOST", "localhost")
HDFS_PORT = os.getenv("HDFS_PORT", "9000")
HDFS_RAW_PATH = os.getenv("HDFS_RAW_PATH", "/user/reddit/raw/")

# Local buffer file before pushing to HDFS
LOCAL_BUFFER = "reddit_buffer.txt"
BUFFER_SIZE = 100  # Number of records before flushing to HDFS


class HDFSWriter:
    """Handles concurrent writing to HDFS using buffer swapping and background flushing."""
    
    def __init__(self, hdfs_path):
        self.hdfs_path = hdfs_path
        self.hdfs_file = f"{self.hdfs_path}reddit_data.txt"
        
        # Active buffer for incoming records
        self.active_buffer = []
        self.buffer_lock = threading.Lock()
        
        # Background flush thread
        self.flush_queue = []
        self.flush_lock = threading.Lock()
        self.flush_thread = None
        self.stop_flush_thread = threading.Event()
        
        self._ensure_hdfs_directory()
        self._ensure_hdfs_file()
        self._start_flush_thread()
    
    def _ensure_hdfs_directory(self):
        """Create HDFS directory if it doesn't exist."""
        try:
            cmd = f"hadoop fs -mkdir -p {self.hdfs_path}"
            subprocess.run(cmd, shell=True, check=True, capture_output=True)
            logging.info(f"✅ HDFS directory ensured: {self.hdfs_path}")
        except subprocess.CalledProcessError as e:
            logging.error(f"❌ Failed to create HDFS directory: {e}")
            logging.error(f"   Error output: {e.stderr.decode()}")
    
    def _ensure_hdfs_file(self):
        """Create empty HDFS file if it doesn't exist."""
        try:
            # Check if file exists
            check_cmd = f"hadoop fs -test -e {self.hdfs_file}"
            result = subprocess.run(check_cmd, shell=True, capture_output=True)
            
            if result.returncode != 0:
                # File doesn't exist, create it
                touch_cmd = f"hadoop fs -touchz {self.hdfs_file}"
                subprocess.run(touch_cmd, shell=True, check=True, capture_output=True)
                logging.info(f"✅ Created HDFS file: {self.hdfs_file}")
        except subprocess.CalledProcessError as e:
            logging.error(f"❌ Failed to ensure HDFS file: {e}")
    
    def _start_flush_thread(self):
        """Start background thread for flushing buffers."""
        self.flush_thread = threading.Thread(target=self._flush_worker, name="FlushWorker", daemon=True)
        self.flush_thread.start()
        logging.info("✅ Background flush thread started")
    
    def _flush_worker(self):
        """Background worker that flushes buffers from queue."""
        while not self.stop_flush_thread.is_set():
            buffer_to_flush = None
            
            # Get buffer from queue
            with self.flush_lock:
                if self.flush_queue:
                    buffer_to_flush = self.flush_queue.pop(0)
            
            if buffer_to_flush:
                self._flush_to_hdfs(buffer_to_flush)
            else:
                # No buffer to flush, sleep briefly
                time.sleep(0.1)
    
    def _flush_to_hdfs(self, buffer):
        """Append buffer to HDFS file using appendToFile."""
        if not buffer:
            return
        
        try:
            # Prepare data to append
            data = ''.join(buffer)
            
            # Use hadoop fs -appendToFile with stdin
            cmd = f"hadoop fs -appendToFile - {self.hdfs_file}"
            process = subprocess.Popen(
                cmd, 
                shell=True, 
                stdin=subprocess.PIPE, 
                stdout=subprocess.PIPE, 
                stderr=subprocess.PIPE
            )
            
            # Send data to stdin
            stdout, stderr = process.communicate(input=data.encode('utf-8'))
            
            if process.returncode == 0:
                logging.info(f"✅ Flushed {len(buffer)} records to HDFS")
            else:
                logging.error(f"❌ Failed to append to HDFS: {stderr.decode()}")
                
        except Exception as e:
            logging.error(f"❌ Error flushing to HDFS: {e}")
    
    def append_record(self, data_type, text, author, subreddit_name):
        """Add record to active buffer and trigger flush if needed."""
        timestamp = datetime.now().isoformat()
        # Clean text for storage (remove newlines, tabs)
        clean_text = text.replace('\n', ' ').replace('\r', ' ').replace('\t', ' ')
        clean_text = ' '.join(clean_text.split())  # Normalize whitespace
        
        # Format: timestamp|type|text|author|subreddit
        record = f"{timestamp}|{data_type}|{clean_text}|{author}|{subreddit_name}\n"
        
        should_flush = False
        
        with self.buffer_lock:
            self.active_buffer.append(record)
            
            # Check if buffer is full
            if len(self.active_buffer) >= BUFFER_SIZE:
                should_flush = True
        
        # Trigger flush outside of lock
        if should_flush:
            self._swap_and_queue_buffer()
    
    def _swap_and_queue_buffer(self):
        """Swap active buffer with new one and queue old buffer for flushing."""
        old_buffer = None
        
        with self.buffer_lock:
            if self.active_buffer:
                # Swap buffers
                old_buffer = self.active_buffer
                self.active_buffer = []
        
        if old_buffer:
            # Add to flush queue
            with self.flush_lock:
                self.flush_queue.append(old_buffer)
                logging.info(f"📦 Queued {len(old_buffer)} records for background flush")
    
    def force_flush(self):
        """Force flush remaining buffer and wait for queue to empty."""
        # Swap and queue current buffer
        self._swap_and_queue_buffer()
        
        # Wait for flush queue to empty
        max_wait = 30  # seconds
        wait_interval = 0.5
        elapsed = 0
        
        while elapsed < max_wait:
            with self.flush_lock:
                if not self.flush_queue:
                    break
            time.sleep(wait_interval)
            elapsed += wait_interval
        
        logging.info("✅ All buffers flushed")
    
    def shutdown(self):
        """Shutdown the flush thread."""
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


def stats_reporter(stats, stop_event, interval=30):
    """Report statistics periodically."""
    while not stop_event.is_set():
        time.sleep(interval)
        if stop_event.is_set():
            break
        s = stats.get_stats()
        logging.info(
            f"📊 Stats: {s['total']} total ({s['posts']} posts, {s['comments']} comments) | "
            f"⏱️  {s['rate_per_min']:.1f} items/min"
        )


def main():
    logging.info("=" * 80)
    logging.info("Reddit to HDFS Data Pipeline")
    logging.info("=" * 80)
    logging.info(f"🚀 Fetching from: r/{subreddit_name}")
    logging.info(f"📁 HDFS path: {HDFS_RAW_PATH}")
    logging.info(f"💾 Buffer size: {BUFFER_SIZE} records\n")
    
    # Get time limit from user
    while True:
        try:
            time_input = input("⏱️  Enter number of seconds to fetch data (e.g., 100): ").strip()
            time_limit = int(time_input)
            if time_limit <= 0:
                print("Please enter a positive number.")
                continue
            break
        except ValueError:
            print("Invalid input. Please enter a number.")
        except EOFError:
            logging.error("No input available. Exiting.")
            return
    
    logging.info(f"⏱️  Time limit set: {time_limit} seconds")
    logging.info(f"⚠️  Data collection will stop automatically after {time_limit} seconds\n")
    
    # Initialize HDFS writer
    hdfs_writer = HDFSWriter(HDFS_RAW_PATH)
    
    # Shared state
    stop_event = threading.Event()
    stats = FetchStats()
    
    # Set timer to stop after specified duration
    timer = threading.Timer(time_limit, stop_event.set)
    timer.daemon = True
    timer.start()
    logging.info(f"⏰ Timer started - will stop in {time_limit} seconds\n")
    
    def submission_worker():
        """Fetch Reddit posts continuously."""
        try:
            for submission in subreddit.stream.submissions(skip_existing=True):
                if stop_event.is_set():
                    break
                
                try:
                    # Get post text (title + selftext for text posts)
                    text = f"{submission.title}"
                    if submission.selftext:
                        text = f"{text} {submission.selftext}"
                    
                    author = str(submission.author) if submission.author else "[deleted]"
                    sub_name = submission.subreddit.display_name
                    
                    # Write to HDFS
                    hdfs_writer.append_record("post", text, author, sub_name)
                    stats.increment_posts()
                    
                    # Log abbreviated text
                    display_text = text[:80] + "..." if len(text) > 80 else text
                    logging.info(f"📝 POST: {display_text}")
                    
                except Exception as e:
                    logging.error(f"❌ Error processing post: {e}")
                    continue
                    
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
                    
                    # Write to HDFS
                    hdfs_writer.append_record("comment", text, author, sub_name)
                    stats.increment_comments()
                    
                    # Log abbreviated text
                    display_text = text[:80] + "..." if len(text) > 80 else text
                    logging.info(f"💬 COMMENT: {display_text}")
                    
                except Exception as e:
                    logging.error(f"❌ Error processing comment: {e}")
                    continue
                    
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
    
    try:
        # Wait for timer to expire or Ctrl+C
        stop_event.wait()
        if not stop_event.is_set():
            # Should not reach here, but just in case
            logging.info("\n⏹️  Time limit reached!")
    except KeyboardInterrupt:
        logging.info("\n⏹️  Interrupted by user...")
        stop_event.set()
    finally:
        # Cancel timer if still running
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
    logging.info(f"⏱️  Runtime: {final_stats['elapsed']:.1f} seconds (target: {time_limit}s)")
    logging.info(f"📈 Average rate: {final_stats['rate_per_min']:.1f} items/minute")
    logging.info(f"💾 Data stored in HDFS: {HDFS_RAW_PATH}")
    logging.info("=" * 80)
    logging.info("\n✅ Ready for Spark processing!")
    logging.info(f"   Run: spark-submit SparkHDFSProcessor to process the collected data\n")


if __name__ == "__main__":
    main()
