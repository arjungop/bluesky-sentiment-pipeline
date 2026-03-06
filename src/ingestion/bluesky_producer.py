"""
Bluesky Firehose -> Kafka Producer (async)
Uses AsyncFirehoseSubscribeReposClient for production-grade throughput.
"""
import asyncio
import json
import os
import random
import re
import time
import signal
import sys
import logging
from kafka import KafkaProducer
from atproto import (
    AsyncFirehoseSubscribeReposClient,
    parse_subscribe_repos_message,
    models,
    CAR,
)
from prometheus_client import start_http_server, Counter, Histogram

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092,localhost:9093,localhost:9094')
KAFKA_TOPIC  = 'bluesky-stream'
SAMPLE_RATE  = float(os.getenv('SAMPLE_RATE', '1.0'))
TEST_MODE    = os.getenv('TEST_MODE', 'false').lower() == 'true'
METRICS_PORT = int(os.getenv('METRICS_PORT', '8000'))

_TECH_HASHTAGS = frozenset({
    'ai','ml','machinelearning','deeplearning','llm','gpt','chatgpt',
    'copilot','openai','anthropic',
    'python','javascript','typescript','golang','rust','cpp','java',
    'react','nextjs','nodejs','svelte','vue','angular',
    'aws','azure','gcp','kubernetes','k8s','docker','devops',
    'cybersecurity','infosec','infosecurity','hacking','ransomware',
    'blockchain','crypto','web3','ethereum','bitcoin','defi','solidity',
    'btc','eth','doge','pepe','memecoin','depin','tao','near','inj','fet',
    'softwareengineering','programming','coding','opensource','github',
    'datascience','bigdata','webdev','frontend','backend','fullstack',
    'microservices','linux','ubuntu','git',
    'saas','mlops','llmops','aiops','rag','fintech',
    'gpu','nvidia','semiconductor','hardware',
    'pytorch','tensorflow','huggingface',
    'cybersec','privacy','zerotrust','appsec','cti','infosecurity',
    'arduino','arduinolibs','arduinolibraries','esp32','esp8266',
    'raspberrypi','rpi','embeddedsystems','iot','maker','makerfaire',
    'electronics','pcb','fpga','embedded',
    # high-frequency missing from original collection
    'devnews','tutorial','tutorials','technology','tech',
    'programminglanguages','rstats','mcp','gamedev','infoq',
})

_ART_SPAM_HASHTAGS = frozenset({
    'aiart','aiartcommunity','aiartwork','aicommunity',
    'digitalart','fantasyart','conceptart','illustration','drawing',
    'artwork','characterdesign','orcart','pixelart','nftart',
    'imagefx','stablecommunity','aiillustration','aigenerated',
    'midjourney','stablediffusion','dalle','comfyui',
    'cosplay','furry','nsfw','fanart',
    'tattoos','tattoo','tattooed','bodyart','piercing',
    'nails','makeup','fashion','ootd','style','beauty',
    'horoscope','astrology','zodiac','dailyhoroscope','weeklyhoroscope',
    'aries','taurus','cancer','leo','virgo','libra',
    'scorpio','sagittarius','capricorn','aquarius','pisces',
    'motivation','mindset','selfcare','wellness','fitness',
    'meditation','manifestation','affirmation',
})

_TECH_KW_RE = re.compile(
    r'\b(artificial intelligence|machine learning|deep learning|neural network|' 
    r'large language model|natural language processing|computer vision|'
    r'reinforcement learning|generative ai|foundation model|'
    r'kubernetes|dockerfile|docker compose|terraform|microservice|'
    r'devops|ci/cd|github actions|continuous integration|continuous deployment|'
    r'cybersecurity|ransomware|vulnerability|zero.?day|infosec|malware|phishing|'
    r'blockchain|cryptocurrency|smart contract|'
    r'open source|pull request|stack overflow|google cloud|'
    r'data science|data pipeline|data engineering|'
    r'vibe cod(e|ing|ed)|'
    r'javascript|typescript|python|golang|kotlin|pytorch|tensorflow|'
    r'openai|anthropic|chatgpt|huggingface|mistral|llama|'
    r'google gemini|gemini ai|gemini flash|gemini ultra|gemini pro|gemini model|'
    r'claude ai|claude sonnet|claude opus|claude haiku|claude model|anthropic claude|'
    r'github|linux|nvidia|semiconductor|arduino|esp32|raspberry pi|'
    r'software engineer(ing)?|tech lead|cloud native|rest api|graphql|'
    r'developer tools|programming language|coding challenge)\b',
    re.IGNORECASE,
)

POSTS_RECEIVED = Counter('posts_received_total',     'Posts passing sample+type')
POSTS_FILTERED = Counter('posts_filtered_total',     'Posts rejected by filter')
KAFKA_SENT     = Counter('kafka_messages_sent_total','Messages sent to Kafka')
KAFKA_FAILURES = Counter('kafka_send_failures_total','Kafka failures')
INGESTION_LAT  = Histogram('ingestion_latency_seconds','Firehose->Kafka latency')


def create_producer():
    servers = [s.strip() for s in KAFKA_BOOTSTRAP_SERVERS.split(',')]
    p = KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        linger_ms=5, batch_size=16384, acks=1,
        retries=3, request_timeout_ms=10000, retry_backoff_ms=50,
    )
    logger.info(f'Kafka connected: {servers}')
    return p


def _is_tech(text, hashtags):
    has_tag = any(t in _TECH_HASHTAGS for t in hashtags)
    has_kw  = bool(_TECH_KW_RE.search(text))
    if not (has_tag or has_kw):
        return False
    if not has_kw and any(t in _ART_SPAM_HASHTAGS for t in hashtags):
        return False
    body = re.sub(r'#\w+', '', text).strip()
    if not has_kw and len(body) < 25:
        return False
    return True


_raw_count = [0]

async def run(producer):
    async def on_message(message):
        _raw_count[0] += 1
        if _raw_count[0] % 500 == 0:
            logger.info(f'Raw firehose msgs: {_raw_count[0]}, sent={int(KAFKA_SENT._value.get())}')
        try:
            commit = parse_subscribe_repos_message(message)
            if not isinstance(commit, models.ComAtprotoSyncSubscribeRepos.Commit):
                return
            if random.random() > SAMPLE_RATE:
                return
            if not commit.blocks:
                return
            car = CAR.from_bytes(commit.blocks)
            for op in commit.ops:
                if op.action != 'create' or 'app.bsky.feed.post' not in op.path:
                    continue
                raw = car.blocks.get(op.cid)
                if not raw:
                    continue
                record = models.get_or_create(raw, strict=False)
                if not isinstance(record, models.AppBskyFeedPost.Record):
                    continue
                text = record.text or ''
                langs = getattr(record, 'langs', None)
                if not langs or 'en' not in langs:
                    continue
                hashtags = [t.lower() for t in re.findall(r'#(\w+)', text)]
                if len(text.strip()) < 30:
                    continue
                POSTS_RECEIVED.inc()
                if not _is_tech(text, hashtags):
                    POSTS_FILTERED.inc()
                    continue
                created_at = record.created_at
                if hasattr(created_at, 'isoformat'):
                    created_at = created_at.isoformat()
                elif not isinstance(created_at, str):
                    created_at = str(created_at)
                payload = {'id': str(op.cid), 'did': commit.repo,
                           'created_at': created_at, 'text': text, 'hashtags': hashtags}
                t0 = time.time()
                fut = producer.send(KAFKA_TOPIC, payload)
                def _ok(m, _t=t0):
                    KAFKA_SENT.inc()
                    INGESTION_LAT.observe(time.time() - _t)
                    n = int(KAFKA_SENT._value.get())
                    if n % 25 == 0:
                        logger.info(f'Kafka sent: {n} total')
                def _err(e):
                    KAFKA_FAILURES.inc()
                    logger.error(f'Kafka error: {e}')
                fut.add_callback(_ok)
                fut.add_errback(_err)
        except Exception as e:
            logger.warning(f'Handler error: {e}')

    while True:
        client = AsyncFirehoseSubscribeReposClient()
        logger.info(f'Connecting to Firehose (sample={SAMPLE_RATE*100:.0f}%)...')
        try:
            await client.start(on_message)
            logger.info('Firehose disconnected - reconnecting...')
        except Exception as e:
            logger.error(f'Firehose error: {e} - retry in 5s')
            await asyncio.sleep(5)


def main():
    try:
        start_http_server(METRICS_PORT)
        logger.info(f'Metrics on :{METRICS_PORT}')
    except OSError as e:
        if 'already in use' in str(e).lower() or getattr(e, 'errno', 0) == 48:
            logger.warning(f'Metrics port busy - skipping')
        else:
            raise
    producer = create_producer()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    def _stop(sig, frame):
        producer.close(); loop.stop(); sys.exit(0)
    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)
    try:
        loop.run_until_complete(run(producer))
    finally:
        producer.close(); loop.close()


if __name__ == '__main__':
    main()
