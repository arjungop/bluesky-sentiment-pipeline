import asyncio
import json
import os
import random
import re
import time
import signal
import sys
import logging
from atproto import FirehoseSubscribeReposClient, parse_subscribe_repos_message, models, CAR

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Config
SAMPLE_RATE = 1.0 # Show everything for the demo

def main():
    try:
        client = FirehoseSubscribeReposClient()
        logger.info("🔥 Connecting to Bluesky Firehose (Live View)...")
        logger.info("⏳ Waiting for posts with hashtags in English...")
    except Exception as e:
        logger.error(f"❌ Failed to create Bluesky client: {e}")
        sys.exit(1)

    post_count = 0

    def signal_handler(sig, frame):
        logger.info(f"\n\n📊 Total posts displayed: {post_count}")
        logger.info("👋 Stopping...")
        try:
            client.stop()
        except:
            pass
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)

    def on_message_handler(message) -> None:
        nonlocal post_count
        
        try:
            commit = parse_subscribe_repos_message(message)
            
            if not isinstance(commit, models.ComAtprotoSyncSubscribeRepos.Commit):
                return
            
            if not commit.blocks:
                return

            car = CAR.from_bytes(commit.blocks)
            
            for op in commit.ops:
                if op.action == 'create' and 'app.bsky.feed.post' in op.path:
                    try:
                        raw_record = car.blocks.get(op.cid)
                        if not raw_record:
                            continue
                        
                        # Parse the record    
                        record = models.get_or_create(raw_record, strict=False)
                        
                        if isinstance(record, models.AppBskyFeedPost.Record):
                            text = record.text or ""
                            
                            # Language Filter
                            if not hasattr(record, 'langs') or not record.langs or 'en' not in record.langs:
                                continue

                            # Hashtag Filter
                            hashtags = re.findall(r"#(\w+)", text)
                            if not hashtags:
                                continue

                            post_count += 1
                            print(f"\n💬 Post #{post_count}")
                            print(f"👤 [Author]: {commit.repo}")
                            print(f"📝 [Text]: {text}")
                            print(f"🏷️  [Hashtags]: {', '.join(['#' + tag for tag in hashtags])}")
                            print("-" * 70)

                    except Exception as e:
                        logger.debug(f"Record processing error: {e}")
                        continue
                        
        except Exception as e:
            logger.warning(f"Stream processing error: {e}")

    # Connection Loop with reconnection logic
    reconnect_attempts = 0
    max_reconnect_attempts = 10
    
    while reconnect_attempts < max_reconnect_attempts:
        try:
            logger.info("🔗 Starting connection...")
            client.start(on_message_handler)
            reconnect_attempts = 0  # Reset on successful connection
        except KeyboardInterrupt:
            logger.info("\n👋 Received interrupt signal")
            break
        except Exception as e:
            reconnect_attempts += 1
            logger.error(f"❌ Connection error (attempt {reconnect_attempts}/{max_reconnect_attempts}): {e}")
            if reconnect_attempts < max_reconnect_attempts:
                logger.info("⏳ Reconnecting in 5 seconds...")
                time.sleep(5)
            else:
                logger.error("❌ Max reconnection attempts reached")
                break
    
    logger.info(f"\n📊 Final count: {post_count} posts displayed")
    logger.info("👋 Shutdown complete")

if __name__ == '__main__':
    main()
