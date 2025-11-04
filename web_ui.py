#!/usr/bin/env python3
"""
Web Link and Image Checker - Web UI

A Flask-based web interface for the link checker with real-time progress updates.

DEPENDENCIES:
    pip install flask aiohttp beautifulsoup4

USAGE:
    python web_ui.py
    Then open http://localhost:5000 in your browser
"""

import asyncio
import csv
import json
import time
import threading
from datetime import datetime
from urllib.parse import urljoin, urlparse, urlunparse
from urllib.robotparser import RobotFileParser
from typing import Set, Dict, List, Tuple, Optional
from dataclasses import dataclass, field
from collections import defaultdict
from pathlib import Path
import queue

from flask import Flask, render_template_string, jsonify, request, send_file, Response

try:
    import aiohttp
except ImportError:
    print("ERROR: aiohttp not installed. Run: pip install aiohttp")
    exit(1)

try:
    from bs4 import BeautifulSoup
except ImportError:
    print("ERROR: beautifulsoup4 not installed. Run: pip install beautifulsoup4")
    exit(1)


# ============================================================================
# CONFIGURATION
# ============================================================================

MAX_PAGES = 200
CONCURRENT_REQUESTS = 10
REQUEST_TIMEOUT = 10
MAX_RETRIES = 2
USER_AGENT = 'Mozilla/5.0 (compatible; LinkChecker/1.0; +http://example.com/bot)'
RESULTS_DIR = Path(__file__).parent / 'results'
RESULTS_DIR.mkdir(exist_ok=True)

BINARY_CONTENT_TYPES = {
    'application/pdf', 'application/zip', 'application/x-rar',
    'video/', 'audio/', 'application/octet-stream'
}


# ============================================================================
# DATA STRUCTURES
# ============================================================================

@dataclass
class CheckResult:
    found_on_page: str
    discovered_url: str
    item_type: str
    status_code: Optional[int] = None
    status_text: str = ''
    content_type: str = ''
    final_url: str = ''
    error: str = ''


@dataclass
class CrawlStats:
    pages_crawled: int = 0
    items_found: int = 0
    items_checked: int = 0
    broken_count: int = 0
    start_time: float = field(default_factory=time.time)
    total_pages_to_crawl: int = 0
    total_items_to_check: int = 0


# ============================================================================
# PROGRESS EVENT SYSTEM
# ============================================================================

class ProgressEmitter:
    """Emits progress events for the web UI."""

    def __init__(self):
        self.queue = queue.Queue()

    def emit(self, event_type: str, data: dict):
        """Emit a progress event."""
        event = {
            'type': event_type,
            'timestamp': datetime.now().isoformat(),
            'data': data
        }
        self.queue.put(event)

    def get_events(self):
        """Generator that yields events as they arrive."""
        while True:
            event = self.queue.get()
            if event is None:  # Sentinel to stop
                break
            yield event


# ============================================================================
# URL UTILITIES
# ============================================================================

def normalize_url(url: str) -> str:
    parsed = urlparse(url)
    normalized = urlunparse((
        parsed.scheme,
        parsed.netloc.lower(),
        parsed.path,
        parsed.params,
        parsed.query,
        ''
    ))
    return normalized


def is_same_domain(url: str, base_domain: str) -> bool:
    parsed = urlparse(url)
    return parsed.netloc.lower() == base_domain.lower()


def is_valid_url(url: str) -> bool:
    parsed = urlparse(url)
    return bool(parsed.scheme in ('http', 'https') and parsed.netloc)


def should_skip_binary(content_type: str) -> bool:
    if not content_type:
        return False
    content_type = content_type.lower()
    for binary_type in BINARY_CONTENT_TYPES:
        if content_type.startswith(binary_type):
            return True
    return False


# ============================================================================
# ROBOTS.TXT HANDLER
# ============================================================================

class RobotsChecker:
    def __init__(self, base_url: str, user_agent: str):
        self.base_url = base_url
        self.user_agent = user_agent
        self.parser = RobotFileParser()
        self.parser.set_url(urljoin(base_url, '/robots.txt'))

    async def fetch_robots(self, session: aiohttp.ClientSession, emitter: ProgressEmitter):
        try:
            async with session.get(
                self.parser.url,
                timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
                allow_redirects=True
            ) as response:
                if response.status == 200:
                    content = await response.text()
                    self.parser.parse(content.splitlines())
                    emitter.emit('log', {'message': f'✓ Loaded robots.txt', 'level': 'success'})
                else:
                    emitter.emit('log', {'message': f'⚠ No robots.txt found (status {response.status})', 'level': 'warning'})
        except Exception as e:
            emitter.emit('log', {'message': f'⚠ Could not fetch robots.txt: {e}', 'level': 'warning'})

    def can_fetch(self, url: str) -> bool:
        return self.parser.can_fetch(self.user_agent, url)


# ============================================================================
# HTTP REQUEST FUNCTIONS
# ============================================================================

async def fetch_url(
    session: aiohttp.ClientSession,
    url: str,
    method: str = 'GET',
    retry_count: int = 0
) -> Tuple[Optional[aiohttp.ClientResponse], Optional[str], Optional[Exception]]:
    try:
        async with session.request(
            method,
            url,
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            allow_redirects=True
        ) as response:
            text_content = None
            if method == 'GET':
                content_type = response.headers.get('Content-Type', '')
                if 'text/html' in content_type.lower():
                    text_content = await response.text(errors='ignore')
            return response, text_content, None
    except asyncio.TimeoutError as e:
        if retry_count < MAX_RETRIES:
            await asyncio.sleep(1)
            return await fetch_url(session, url, method, retry_count + 1)
        return None, None, e
    except Exception as e:
        if retry_count < MAX_RETRIES:
            await asyncio.sleep(1)
            return await fetch_url(session, url, method, retry_count + 1)
        return None, None, e


async def check_url(
    session: aiohttp.ClientSession,
    url: str
) -> Tuple[Optional[int], str, str, str, str]:
    response, _, error = await fetch_url(session, url, method='HEAD')
    if response and response.status == 405:
        response, _, error = await fetch_url(session, url, method='GET')

    if error:
        return None, 'broken', '', url, str(error)

    if response:
        status_code = response.status
        content_type = response.headers.get('Content-Type', '')
        final_url = str(response.url)
        status_text = 'ok' if 200 <= status_code < 400 else 'broken'
        return status_code, status_text, content_type, final_url, ''

    return None, 'broken', '', url, 'Unknown error'


# ============================================================================
# HTML PARSING
# ============================================================================

def extract_links_and_images(html: str, base_url: str) -> Tuple[List[str], List[str]]:
    soup = BeautifulSoup(html, 'html.parser')
    links = []
    images = []

    for tag in soup.find_all('a', href=True):
        href = tag['href'].strip()
        if href and not href.startswith(('javascript:', 'mailto:', 'tel:')):
            absolute_url = urljoin(base_url, href)
            if is_valid_url(absolute_url):
                links.append(normalize_url(absolute_url))

    for tag in soup.find_all('img', src=True):
        src = tag['src'].strip()
        if src:
            absolute_url = urljoin(base_url, src)
            if is_valid_url(absolute_url):
                images.append(normalize_url(absolute_url))

    for tag in soup.find_all('source', srcset=True):
        srcset = tag['srcset'].strip()
        for item in srcset.split(','):
            url_part = item.strip().split()[0]
            if url_part:
                absolute_url = urljoin(base_url, url_part)
                if is_valid_url(absolute_url):
                    images.append(normalize_url(absolute_url))

    return links, images


# ============================================================================
# MAIN CRAWLER (WITH PROGRESS EVENTS)
# ============================================================================

class WebCrawler:
    def __init__(self, root_url: str, max_pages: int, emitter: ProgressEmitter, concurrency: int = CONCURRENT_REQUESTS):
        self.root_url = normalize_url(root_url)
        self.base_domain = urlparse(self.root_url).netloc
        self.max_pages = max_pages
        self.emitter = emitter
        self.concurrency = concurrency

        self.visited_pages: Set[str] = set()
        self.to_crawl: List[str] = [self.root_url]
        self.found_items: Dict[str, List[Tuple[str, str]]] = defaultdict(list)
        self.results: List[CheckResult] = []
        self.stats = CrawlStats()

        self.robots_checker: Optional[RobotsChecker] = None
        self.semaphore = None  # Will be created in crawl() method

    async def crawl(self):
        # Create semaphore in the correct event loop context
        if self.semaphore is None:
            self.semaphore = asyncio.Semaphore(self.concurrency)
        
        headers = {'User-Agent': USER_AGENT}

        async with aiohttp.ClientSession(headers=headers) as session:
            self.emitter.emit('log', {'message': f'🔍 Starting crawl of {self.root_url}', 'level': 'info'})
            max_pages_display = 'Unlimited' if self.max_pages >= 999999999 else str(self.max_pages)
            self.emitter.emit('log', {'message': f'Max pages: {max_pages_display} | Concurrency: {self.concurrency}', 'level': 'info'})

            # Load robots.txt
            self.robots_checker = RobotsChecker(self.root_url, USER_AGENT)
            await self.robots_checker.fetch_robots(session, self.emitter)

            # Crawl pages
            self.stats.total_pages_to_crawl = self.max_pages
            while self.to_crawl and len(self.visited_pages) < self.max_pages:
                url = self.to_crawl.pop(0)

                if url in self.visited_pages:
                    continue
                if not is_same_domain(url, self.base_domain):
                    continue
                if not self.robots_checker.can_fetch(url):
                    self.emitter.emit('log', {'message': f'⊘ Skipped (robots.txt): {url[:80]}...', 'level': 'warning'})
                    continue

                await self.crawl_page(session, url)
                self.stats.pages_crawled += 1

                # Emit progress
                progress = (self.stats.pages_crawled / self.max_pages) * 100
                elapsed = time.time() - self.stats.start_time
                pages_per_sec = self.stats.pages_crawled / elapsed if elapsed > 0 else 0
                remaining_pages = min(self.max_pages - self.stats.pages_crawled, len(self.to_crawl))
                eta_seconds = remaining_pages / pages_per_sec if pages_per_sec > 0 else 0

                self.emitter.emit('progress', {
                    'phase': 'crawling',
                    'current': self.stats.pages_crawled,
                    'total': self.max_pages,
                    'percent': min(progress, 100),
                    'eta_seconds': eta_seconds,
                    'items_found': self.stats.items_found
                })

                if self.stats.pages_crawled % 5 == 0:
                    self.emitter.emit('log', {
                        'message': f'📄 Crawled {self.stats.pages_crawled} pages, found {self.stats.items_found} items',
                        'level': 'info'
                    })

            self.emitter.emit('log', {
                'message': f'✓ Crawling complete: {self.stats.pages_crawled} pages, {self.stats.items_found} items',
                'level': 'success'
            })

            # Check all found items
            await self.check_all_items(session)

    async def crawl_page(self, session: aiohttp.ClientSession, url: str):
        self.visited_pages.add(url)
        response, html, error = await fetch_url(session, url, method='GET')

        if error or not response:
            return

        content_type = response.headers.get('Content-Type', '')
        if 'text/html' not in content_type.lower():
            return
        if should_skip_binary(content_type):
            return
        if not html:
            return

        links, images = extract_links_and_images(html, url)

        for link in links:
            if link not in self.found_items:
                self.stats.items_found += 1
            self.found_items[link].append((url, 'link'))
            if is_same_domain(link, self.base_domain) and link not in self.visited_pages:
                if link not in self.to_crawl:
                    self.to_crawl.append(link)

        for image in images:
            if image not in self.found_items:
                self.stats.items_found += 1
            self.found_items[image].append((url, 'image'))

    async def check_all_items(self, session: aiohttp.ClientSession):
        self.stats.total_items_to_check = sum(len(sources) for sources in self.found_items.values())

        self.emitter.emit('log', {
            'message': f'🔗 Checking {len(self.found_items)} unique URLs ({self.stats.total_items_to_check} total items)...',
            'level': 'info'
        })

        tasks = []
        for url, sources in self.found_items.items():
            for source_page, item_type in sources:
                tasks.append(self.check_item(session, url, source_page, item_type))

        start_time = time.time()
        for i, coro in enumerate(asyncio.as_completed(tasks), 1):
            await coro

            if i % 10 == 0 or i == len(tasks):
                elapsed = time.time() - start_time
                items_per_sec = i / elapsed if elapsed > 0 else 0
                remaining = len(tasks) - i
                eta_seconds = remaining / items_per_sec if items_per_sec > 0 else 0

                progress = (i / len(tasks)) * 100
                self.emitter.emit('progress', {
                    'phase': 'checking',
                    'current': i,
                    'total': len(tasks),
                    'percent': progress,
                    'eta_seconds': eta_seconds,
                    'broken_count': self.stats.broken_count
                })

        self.emitter.emit('log', {
            'message': f'✓ Check complete: {self.stats.items_checked} items checked',
            'level': 'success'
        })
        self.emitter.emit('log', {
            'message': f'❌ Broken: {self.stats.broken_count} | ✅ OK: {self.stats.items_checked - self.stats.broken_count}',
            'level': 'info'
        })

    async def check_item(
        self,
        session: aiohttp.ClientSession,
        url: str,
        source_page: str,
        item_type: str
    ):
        async with self.semaphore:
            status_code, status_text, content_type, final_url, error = await check_url(session, url)

            result = CheckResult(
                found_on_page=source_page,
                discovered_url=url,
                item_type=item_type,
                status_code=status_code,
                status_text=status_text,
                content_type=content_type,
                final_url=final_url,
                error=error
            )

            self.results.append(result)
            self.stats.items_checked += 1

            if status_text == 'broken':
                self.stats.broken_count += 1

    def write_csv(self, filename: str):
        with open(filename, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow([
                'found_on_page', 'discovered_url', 'item_type', 'status_code',
                'status_text', 'content_type', 'final_url', 'error'
            ])
            for result in self.results:
                writer.writerow([
                    result.found_on_page, result.discovered_url, result.item_type,
                    result.status_code if result.status_code else '',
                    result.status_text, result.content_type, result.final_url, result.error
                ])


# ============================================================================
# FLASK WEB APP
# ============================================================================

app = Flask(__name__)
app.config['SECRET_KEY'] = 'link-checker-secret-key-change-in-production'

# Store active crawls
active_crawls = {}


HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Link & Image Checker</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }
        .container {
            max-width: 1200px;
            margin: 0 auto;
            background: white;
            border-radius: 12px;
            box-shadow: 0 20px 60px rgba(0,0,0,0.3);
            overflow: hidden;
        }
        .header {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 30px;
            text-align: center;
        }
        .header h1 { font-size: 2.5em; margin-bottom: 10px; }
        .header p { opacity: 0.9; font-size: 1.1em; }
        .content { padding: 30px; }
        .form-group {
            margin-bottom: 20px;
        }
        label {
            display: block;
            font-weight: 600;
            margin-bottom: 8px;
            color: #333;
        }
        input[type="url"], input[type="number"] {
            width: 100%;
            padding: 12px;
            border: 2px solid #e0e0e0;
            border-radius: 6px;
            font-size: 16px;
            transition: border-color 0.3s;
        }
        input:focus {
            outline: none;
            border-color: #667eea;
        }
        .settings-grid {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 20px;
        }
        button {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            border: none;
            padding: 15px 40px;
            font-size: 18px;
            font-weight: 600;
            border-radius: 6px;
            cursor: pointer;
            transition: transform 0.2s, box-shadow 0.2s;
            width: 100%;
        }
        button:hover { transform: translateY(-2px); box-shadow: 0 5px 20px rgba(102, 126, 234, 0.4); }
        button:active { transform: translateY(0); }
        button:disabled {
            background: #ccc;
            cursor: not-allowed;
            transform: none;
        }
        .progress-section {
            display: none;
            margin-top: 30px;
        }
        .progress-section.active { display: block; }
        .progress-bar-container {
            background: #f0f0f0;
            border-radius: 10px;
            height: 30px;
            overflow: hidden;
            margin: 15px 0;
        }
        .progress-bar {
            height: 100%;
            background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
            width: 0%;
            transition: width 0.3s;
            display: flex;
            align-items: center;
            justify-content: center;
            color: white;
            font-weight: 600;
            font-size: 14px;
        }
        .progress-info {
            display: flex;
            justify-content: space-between;
            margin: 10px 0;
            font-size: 14px;
            color: #666;
        }
        .log-container {
            background: #f8f9fa;
            border: 1px solid #e0e0e0;
            border-radius: 6px;
            padding: 15px;
            max-height: 400px;
            overflow-y: auto;
            margin: 20px 0;
            font-family: 'Monaco', 'Courier New', monospace;
            font-size: 13px;
        }
        .log-entry {
            padding: 5px 0;
            border-bottom: 1px solid #eee;
        }
        .log-entry:last-child { border-bottom: none; }
        .log-timestamp {
            color: #999;
            margin-right: 10px;
        }
        .log-info { color: #0066cc; }
        .log-success { color: #28a745; }
        .log-warning { color: #ff9800; }
        .log-error { color: #dc3545; }
        .download-btn {
            background: #28a745;
            display: none;
            margin-top: 20px;
        }
        .download-btn.active { display: block; }
        .stats {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 15px;
            margin: 20px 0;
        }
        .stat-card {
            background: #f8f9fa;
            padding: 15px;
            border-radius: 6px;
            text-align: center;
        }
        .stat-value {
            font-size: 2em;
            font-weight: 700;
            color: #667eea;
        }
        .stat-label {
            color: #666;
            font-size: 0.9em;
            margin-top: 5px;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🔗 Link & Image Checker</h1>
            <p>Crawl websites and find broken links and images</p>
        </div>

        <div class="content">
            <form id="crawlForm">
                <div class="form-group">
                    <label for="url">Website URL</label>
                    <input type="url" id="url" name="url" placeholder="https://example.com" required>
                </div>

                <div class="settings-grid">
                    <div class="form-group">
                        <label for="maxPages">Max Pages to Crawl <span style="font-weight: normal; color: #666; font-size: 0.9em;">(optional - leave empty for unlimited)</span></label>
                        <input type="number" id="maxPages" name="maxPages" placeholder="Unlimited" min="1">
                    </div>

                    <div class="form-group">
                        <label for="concurrency">Concurrent Requests</label>
                        <input type="number" id="concurrency" name="concurrency" value="10" min="1" max="50">
                    </div>
                </div>

                <button type="button" id="startBtn">Start Crawl</button>
            </form>

            <div id="progressSection" class="progress-section">
                <h3 id="phaseTitle">Crawling Pages...</h3>
                <div class="progress-bar-container">
                    <div id="progressBar" class="progress-bar">0%</div>
                </div>
                <div class="progress-info">
                    <span id="progressText">0 / 0</span>
                    <span id="etaText">ETA: calculating...</span>
                </div>

                <div class="stats">
                    <div class="stat-card">
                        <div class="stat-value" id="statCrawled">0</div>
                        <div class="stat-label">Pages Crawled</div>
                    </div>
                    <div class="stat-card">
                        <div class="stat-value" id="statFound">0</div>
                        <div class="stat-label">Items Found</div>
                    </div>
                    <div class="stat-card">
                        <div class="stat-value" id="statChecked">0</div>
                        <div class="stat-label">Items Checked</div>
                    </div>
                    <div class="stat-card">
                        <div class="stat-value" id="statBroken">0</div>
                        <div class="stat-label">Broken Items</div>
                    </div>
                </div>

                <h3>Activity Log</h3>
                <div id="logContainer" class="log-container"></div>

                <button id="downloadBtn" class="download-btn">📥 Download Results CSV</button>
            </div>
        </div>
    </div>

    <script>
        let eventSource = null;
        let crawlId = null;

        // Use button click instead of form submit to avoid form reset issues
        document.getElementById('startBtn').addEventListener('click', async (e) => {
            e.preventDefault();
            e.stopPropagation();

            // Get references to form inputs
            const urlInput = document.getElementById('url');
            const maxPagesInput = document.getElementById('maxPages');
            const concurrencyInput = document.getElementById('concurrency');
            
            // Get and validate values
            const url = urlInput.value.trim();
            // If maxPages is empty, use a very large number (effectively unlimited)
            const maxPagesValue = maxPagesInput.value.trim();
            const maxPages = maxPagesValue === '' ? 999999999 : parseInt(maxPagesValue) || 999999999;
            const concurrency = parseInt(concurrencyInput.value) || 10;

            // Validate URL is not empty
            if (!url) {
                alert('Please enter a website URL');
                urlInput.focus();
                return;
            }

            // Validate URL format
            try {
                new URL(url);
            } catch (e) {
                alert('Please enter a valid URL (must start with http:// or https://)');
                urlInput.focus();
                return;
            }

            // Store values in variables to preserve them (keep empty string for unlimited)
            const savedUrl = url;
            const savedMaxPages = maxPagesValue === '' ? '' : maxPages;
            const savedConcurrency = concurrency;

            // Disable form inputs during crawl
            urlInput.disabled = true;
            maxPagesInput.disabled = true;
            concurrencyInput.disabled = true;
            document.getElementById('startBtn').disabled = true;
            document.getElementById('startBtn').textContent = 'Crawling...';

            // Show progress section
            document.getElementById('progressSection').classList.add('active');
            document.getElementById('downloadBtn').classList.remove('active');
            document.getElementById('logContainer').innerHTML = '';

            // Helper function to restore form state
            const restoreForm = () => {
                urlInput.disabled = false;
                maxPagesInput.disabled = false;
                concurrencyInput.disabled = false;
                document.getElementById('startBtn').disabled = false;
                document.getElementById('startBtn').textContent = 'Start Crawl';
                // Ensure values are preserved (empty string shows as empty input)
                urlInput.value = savedUrl;
                maxPagesInput.value = savedMaxPages === '' ? '' : savedMaxPages;
                concurrencyInput.value = savedConcurrency;
            };

            // Start crawl
            try {
                const response = await fetch('/start_crawl', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ 
                        url: savedUrl, 
                        max_pages: maxPages,  // Use the calculated value (999999999 for unlimited)
                        concurrency: savedConcurrency 
                    })
                });

                let data;
                const contentType = response.headers.get('content-type');
                if (contentType && contentType.includes('application/json')) {
                    data = await response.json();
                } else {
                    // If response is not JSON, get text
                    const text = await response.text();
                    throw new Error(`Server error (${response.status}): ${text.substring(0, 200)}`);
                }
                
                if (!response.ok) {
                    // Show error message
                    restoreForm();
                    addLogEntry({
                        timestamp: new Date().toISOString(),
                        message: `❌ Error: ${data.error || 'Failed to start crawl'}`,
                        level: 'error'
                    });
                    return;
                }
                
                crawlId = data.crawl_id;
                
                // Re-enable form inputs (but keep URL visible)
                urlInput.disabled = false;
                maxPagesInput.disabled = false;
                concurrencyInput.disabled = false;
                
            } catch (error) {
                // Handle network or parsing errors
                restoreForm();
                addLogEntry({
                    timestamp: new Date().toISOString(),
                    message: `❌ Error: ${error.message || 'Failed to start crawl'}`,
                    level: 'error'
                });
                return;
            }

            // Connect to SSE stream
            eventSource = new EventSource(`/stream/${crawlId}`);

            eventSource.addEventListener('progress', (e) => {
                const data = JSON.parse(e.data);
                updateProgress(data);
            });

            eventSource.addEventListener('log', (e) => {
                const data = JSON.parse(e.data);
                addLogEntry(data);
            });

            eventSource.addEventListener('complete', (e) => {
                const data = JSON.parse(e.data);
                onComplete(data);
            });

            eventSource.onerror = (e) => {
                console.error('EventSource error:', e);
                if (eventSource.readyState === EventSource.CLOSED) {
                    // Connection closed, restore form
                    const urlInput = document.getElementById('url');
                    const maxPagesInput = document.getElementById('maxPages');
                    const concurrencyInput = document.getElementById('concurrency');
                    urlInput.disabled = false;
                    maxPagesInput.disabled = false;
                    concurrencyInput.disabled = false;
                    document.getElementById('startBtn').disabled = false;
                    document.getElementById('startBtn').textContent = 'Start Crawl';
                }
            };
        });

        function updateProgress(data) {
            const percent = Math.round(data.percent);
            document.getElementById('progressBar').style.width = percent + '%';
            document.getElementById('progressBar').textContent = percent + '%';
            
            // Show "Unlimited" if total is very large (unlimited crawl)
            const totalDisplay = data.total >= 999999999 ? 'Unlimited' : data.total;
            document.getElementById('progressText').textContent = `${data.current} / ${totalDisplay}`;

            if (data.eta_seconds !== undefined) {
                const eta = formatETA(data.eta_seconds);
                document.getElementById('etaText').textContent = data.total >= 999999999 ? 'ETA: calculating...' : `ETA: ${eta}`;
            }

            if (data.phase === 'crawling') {
                document.getElementById('phaseTitle').textContent = 'Crawling Pages...';
                document.getElementById('statCrawled').textContent = data.current;
                if (data.items_found !== undefined) {
                    document.getElementById('statFound').textContent = data.items_found;
                }
            } else if (data.phase === 'checking') {
                document.getElementById('phaseTitle').textContent = 'Checking Links & Images...';
                document.getElementById('statChecked').textContent = data.current;
                if (data.broken_count !== undefined) {
                    document.getElementById('statBroken').textContent = data.broken_count;
                }
            }
        }

        function addLogEntry(data) {
            const logContainer = document.getElementById('logContainer');
            const entry = document.createElement('div');
            entry.className = `log-entry log-${data.level}`;

            // Format timestamp, with fallback if invalid
            let timestamp = '';
            if (data.timestamp) {
                try {
                    const date = new Date(data.timestamp);
                    if (!isNaN(date.getTime())) {
                        timestamp = date.toLocaleTimeString();
                    } else {
                        timestamp = new Date().toLocaleTimeString();
                    }
                } catch (e) {
                    timestamp = new Date().toLocaleTimeString();
                }
            } else {
                timestamp = new Date().toLocaleTimeString();
            }
            
            entry.innerHTML = `<span class="log-timestamp">[${timestamp}]</span>${data.message}`;

            logContainer.appendChild(entry);
            logContainer.scrollTop = logContainer.scrollHeight;
        }

        function formatETA(seconds) {
            if (seconds === 0 || !isFinite(seconds)) return 'calculating...';
            if (seconds < 60) return `${Math.round(seconds)}s`;
            if (seconds < 3600) {
                const mins = Math.floor(seconds / 60);
                const secs = Math.round(seconds % 60);
                return `${mins}m ${secs}s`;
            }
            const hours = Math.floor(seconds / 3600);
            const mins = Math.floor((seconds % 3600) / 60);
            return `${hours}h ${mins}m`;
        }

        function onComplete(data) {
            eventSource.close();
            
            // Re-enable all form inputs (they were disabled during crawl)
            const urlInput = document.getElementById('url');
            const maxPagesInput = document.getElementById('maxPages');
            const concurrencyInput = document.getElementById('concurrency');
            
            urlInput.disabled = false;
            maxPagesInput.disabled = false;
            concurrencyInput.disabled = false;
            
            document.getElementById('startBtn').disabled = false;
            document.getElementById('startBtn').textContent = 'Start Crawl';
            document.getElementById('phaseTitle').textContent = '✓ Crawl Complete!';
            document.getElementById('downloadBtn').classList.add('active');

            addLogEntry({
                timestamp: new Date().toISOString(),
                message: `🎉 All done! Found ${data.broken_count} broken items out of ${data.total_checked} checked.`,
                level: 'success'
            });
        }

        document.getElementById('downloadBtn').addEventListener('click', () => {
            window.location.href = `/download/${crawlId}`;
        });
    </script>
</body>
</html>
"""


@app.route('/')
def index():
    return render_template_string(HTML_TEMPLATE)


@app.route('/start_crawl', methods=['POST'])
def start_crawl():
    try:
        data = request.json
        if not data or 'url' not in data:
            return jsonify({'error': 'Missing URL parameter'}), 400
        
        url = data['url']
        max_pages = data.get('max_pages', MAX_PAGES)
        concurrency = data.get('concurrency', CONCURRENT_REQUESTS)

        # Validate inputs
        # Allow very large numbers (effectively unlimited)
        if max_pages < 1:
            return jsonify({'error': 'max_pages must be at least 1'}), 400
        if concurrency < 1 or concurrency > 100:
            return jsonify({'error': 'concurrency must be between 1 and 100'}), 400
        if not is_valid_url(url):
            return jsonify({'error': 'Invalid URL format'}), 400

        # Generate unique crawl ID
        crawl_id = f"{int(time.time())}_{hash(url) % 10000}"

        # Create emitter and crawler
        emitter = ProgressEmitter()
        crawler = WebCrawler(url, max_pages, emitter, concurrency)

        # Store in active crawls
        active_crawls[crawl_id] = {
            'emitter': emitter,
            'crawler': crawler,
            'completed': False
        }

        # Start crawl in background thread
        def run_crawl():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

            try:
                loop.run_until_complete(crawler.crawl())

                # Save results
                output_file = RESULTS_DIR / f'results_{crawl_id}.csv'
                crawler.write_csv(str(output_file))

                active_crawls[crawl_id]['completed'] = True
                active_crawls[crawl_id]['output_file'] = output_file

                # Emit completion event
                emitter.emit('complete', {
                    'total_checked': crawler.stats.items_checked,
                    'broken_count': crawler.stats.broken_count
                })

            except Exception as e:
                emitter.emit('log', {
                    'message': f'❌ Error during crawl: {str(e)}',
                    'level': 'error'
                })
                emitter.emit('complete', {
                    'total_checked': crawler.stats.items_checked,
                    'broken_count': crawler.stats.broken_count,
                    'error': str(e)
                })
            finally:
                emitter.queue.put(None)  # Sentinel to stop stream
                loop.close()

        thread = threading.Thread(target=run_crawl, daemon=True)
        thread.start()

        return jsonify({'crawl_id': crawl_id})
    
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'error': f'Server error: {str(e)}'}), 500


@app.route('/stream/<crawl_id>')
def stream(crawl_id):
    def event_stream():
        if crawl_id not in active_crawls:
            yield f"data: {json.dumps({'error': 'Crawl not found'})}\n\n"
            return

        emitter = active_crawls[crawl_id]['emitter']

        for event in emitter.get_events():
            event_type = event['type']
            # Include timestamp in the data payload so it's available to the client
            event_payload = {
                'timestamp': event['timestamp'],
                **event['data']
            }
            event_data = json.dumps(event_payload)
            yield f"event: {event_type}\ndata: {event_data}\n\n"

    return Response(event_stream(), mimetype='text/event-stream')


@app.route('/download/<crawl_id>')
def download(crawl_id):
    if crawl_id not in active_crawls:
        return "Crawl not found", 404

    if not active_crawls[crawl_id]['completed']:
        return "Crawl not yet complete", 400

    output_file = active_crawls[crawl_id]['output_file']

    return send_file(
        output_file,
        as_attachment=True,
        download_name=f'link_check_results_{crawl_id}.csv',
        mimetype='text/csv'
    )


if __name__ == '__main__':
    print("\n" + "="*60)
    print("🌐 Link & Image Checker - Web UI")
    print("="*60)
    print("\n✓ Server starting on http://localhost:5000")
    print("✓ Open this URL in your browser to begin\n")
    print("Press Ctrl+C to stop the server\n")

    app.run(debug=True, host='0.0.0.0', port=5000, threaded=True)
