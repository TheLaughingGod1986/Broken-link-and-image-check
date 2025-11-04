#!/usr/bin/env python3
"""
Web Link and Image Checker

Crawls a website and checks all links and images for broken resources.

USAGE:
    python link_checker.py https://example.com

DEPENDENCIES:
    pip install aiohttp beautifulsoup4 aiofiles

OPTIONAL:
    pip install aiodns tqdm  # for faster DNS resolution and progress bars

OUTPUT:
    results.csv with columns:
    found_on_page,discovered_url,item_type,status_code,status_text,content_type,final_url,error

CONFIGURATION:
    Edit constants below to adjust:
    - MAX_PAGES: maximum pages to crawl (default 200)
    - CONCURRENT_REQUESTS: concurrent HTTP requests (default 10)
    - REQUEST_TIMEOUT: timeout in seconds (default 10)
    - MAX_RETRIES: retry attempts on network errors (default 2)
    - USER_AGENT: custom User-Agent header
"""

import asyncio
import csv
import argparse
import sys
from urllib.parse import urljoin, urlparse, urlunparse
from urllib.robotparser import RobotFileParser
from typing import Set, Dict, List, Tuple, Optional
from dataclasses import dataclass, field
from collections import defaultdict
import time

try:
    import aiohttp
except ImportError:
    print("ERROR: aiohttp not installed. Run: pip install aiohttp")
    sys.exit(1)

try:
    from bs4 import BeautifulSoup
except ImportError:
    print("ERROR: beautifulsoup4 not installed. Run: pip install beautifulsoup4")
    sys.exit(1)

try:
    from tqdm import tqdm
    TQDM_AVAILABLE = True
except ImportError:
    TQDM_AVAILABLE = False


# ============================================================================
# CONFIGURATION
# ============================================================================

MAX_PAGES = 200
CONCURRENT_REQUESTS = 10
REQUEST_TIMEOUT = 10  # seconds
MAX_RETRIES = 2
USER_AGENT = 'Mozilla/5.0 (compatible; LinkChecker/1.0; +http://example.com/bot)'
OUTPUT_FILE = 'results.csv'

# Binary content types to skip when crawling (but we still check images)
BINARY_CONTENT_TYPES = {
    'application/pdf', 'application/zip', 'application/x-rar',
    'video/', 'audio/', 'application/octet-stream'
}


# ============================================================================
# DATA STRUCTURES
# ============================================================================

@dataclass
class CheckResult:
    """Result of checking a single URL"""
    found_on_page: str
    discovered_url: str
    item_type: str  # 'link' or 'image'
    status_code: Optional[int] = None
    status_text: str = ''  # 'ok' or 'broken'
    content_type: str = ''
    final_url: str = ''
    error: str = ''


@dataclass
class CrawlStats:
    """Statistics for the crawl"""
    pages_crawled: int = 0
    items_found: int = 0
    items_checked: int = 0
    broken_count: int = 0
    start_time: float = field(default_factory=time.time)


# ============================================================================
# URL NORMALIZATION AND VALIDATION
# ============================================================================

def normalize_url(url: str) -> str:
    """
    Normalize URL by removing fragment and ensuring consistent format.
    """
    parsed = urlparse(url)
    # Remove fragment (e.g., #section)
    normalized = urlunparse((
        parsed.scheme,
        parsed.netloc.lower(),  # lowercase domain
        parsed.path,
        parsed.params,
        parsed.query,
        ''  # no fragment
    ))
    return normalized


def is_same_domain(url: str, base_domain: str) -> bool:
    """Check if URL belongs to the same domain as base."""
    parsed = urlparse(url)
    return parsed.netloc.lower() == base_domain.lower()


def is_valid_url(url: str) -> bool:
    """Check if URL has valid scheme and netloc."""
    parsed = urlparse(url)
    return bool(parsed.scheme in ('http', 'https') and parsed.netloc)


def should_skip_binary(content_type: str) -> bool:
    """Check if content type is binary and should be skipped for crawling."""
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
    """Handle robots.txt checking for a domain."""

    def __init__(self, base_url: str, user_agent: str):
        self.base_url = base_url
        self.user_agent = user_agent
        self.parser = RobotFileParser()
        self.parser.set_url(urljoin(base_url, '/robots.txt'))

    async def fetch_robots(self, session: aiohttp.ClientSession):
        """Fetch and parse robots.txt."""
        try:
            async with session.get(
                self.parser.url,
                timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
                allow_redirects=True
            ) as response:
                if response.status == 200:
                    content = await response.text()
                    self.parser.parse(content.splitlines())
                    print(f"✓ Loaded robots.txt from {self.parser.url}")
                else:
                    print(f"⚠ No robots.txt found (status {response.status}), allowing all URLs")
        except Exception as e:
            print(f"⚠ Could not fetch robots.txt: {e}, allowing all URLs")

    def can_fetch(self, url: str) -> bool:
        """Check if URL can be fetched according to robots.txt."""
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
    """
    Fetch a URL with retries.
    Returns: (response, text_content, error)
    """
    try:
        async with session.request(
            method,
            url,
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
            allow_redirects=True
        ) as response:
            # For HEAD requests, we don't read content
            text_content = None
            if method == 'GET':
                # Only read text if it's not too large
                content_type = response.headers.get('Content-Type', '')
                if 'text/html' in content_type.lower():
                    text_content = await response.text(errors='ignore')

            return response, text_content, None

    except asyncio.TimeoutError as e:
        if retry_count < MAX_RETRIES:
            await asyncio.sleep(1)  # brief pause before retry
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
    """
    Check if a URL is accessible.
    Returns: (status_code, status_text, content_type, final_url, error)
    """
    # Try HEAD first
    response, _, error = await fetch_url(session, url, method='HEAD')

    # If HEAD failed with 405 (Method Not Allowed), try GET
    if response and response.status == 405:
        response, _, error = await fetch_url(session, url, method='GET')

    if error:
        return None, 'broken', '', url, str(error)

    if response:
        status_code = response.status
        content_type = response.headers.get('Content-Type', '')
        final_url = str(response.url)

        # 2xx and 3xx are OK (3xx are followed by aiohttp automatically)
        if 200 <= status_code < 400:
            status_text = 'ok'
        else:
            status_text = 'broken'

        return status_code, status_text, content_type, final_url, ''

    return None, 'broken', '', url, 'Unknown error'


# ============================================================================
# HTML PARSING
# ============================================================================

def extract_links_and_images(
    html: str,
    base_url: str
) -> Tuple[List[str], List[str]]:
    """
    Extract all links and images from HTML content.
    Returns: (links, images)
    """
    soup = BeautifulSoup(html, 'html.parser')
    links = []
    images = []

    # Extract links from <a> tags
    for tag in soup.find_all('a', href=True):
        href = tag['href'].strip()
        if href and not href.startswith(('javascript:', 'mailto:', 'tel:')):
            absolute_url = urljoin(base_url, href)
            if is_valid_url(absolute_url):
                links.append(normalize_url(absolute_url))

    # Extract images from <img> tags
    for tag in soup.find_all('img', src=True):
        src = tag['src'].strip()
        if src:
            absolute_url = urljoin(base_url, src)
            if is_valid_url(absolute_url):
                images.append(normalize_url(absolute_url))

    # Extract images from <picture><source> tags
    for tag in soup.find_all('source', srcset=True):
        srcset = tag['srcset'].strip()
        # srcset can have multiple URLs with descriptors, parse them
        for item in srcset.split(','):
            url_part = item.strip().split()[0]  # take URL, ignore descriptor
            if url_part:
                absolute_url = urljoin(base_url, url_part)
                if is_valid_url(absolute_url):
                    images.append(normalize_url(absolute_url))

    return links, images


# ============================================================================
# MAIN CRAWLER
# ============================================================================

class WebCrawler:
    """Main crawler class that orchestrates the crawling and checking."""

    def __init__(self, root_url: str, max_pages: int = MAX_PAGES):
        self.root_url = normalize_url(root_url)
        self.base_domain = urlparse(self.root_url).netloc
        self.max_pages = max_pages

        self.visited_pages: Set[str] = set()
        self.to_crawl: List[str] = [self.root_url]
        self.found_items: Dict[str, List[Tuple[str, str]]] = defaultdict(list)  # url -> [(source_page, type)]
        self.results: List[CheckResult] = []
        self.stats = CrawlStats()

        self.robots_checker: Optional[RobotsChecker] = None
        self.semaphore = asyncio.Semaphore(CONCURRENT_REQUESTS)

    async def crawl(self):
        """Main crawl loop."""
        headers = {'User-Agent': USER_AGENT}

        async with aiohttp.ClientSession(headers=headers) as session:
            # Load robots.txt
            self.robots_checker = RobotsChecker(self.root_url, USER_AGENT)
            await self.robots_checker.fetch_robots(session)

            # Crawl pages
            print(f"\n🔍 Starting crawl of {self.root_url}")
            print(f"   Max pages: {self.max_pages}")
            print(f"   Concurrent requests: {CONCURRENT_REQUESTS}\n")

            while self.to_crawl and len(self.visited_pages) < self.max_pages:
                url = self.to_crawl.pop(0)

                if url in self.visited_pages:
                    continue

                if not is_same_domain(url, self.base_domain):
                    continue

                if not self.robots_checker.can_fetch(url):
                    print(f"⊘ Skipping {url} (disallowed by robots.txt)")
                    continue

                await self.crawl_page(session, url)
                self.stats.pages_crawled += 1

                if self.stats.pages_crawled % 10 == 0:
                    print(f"   Crawled {self.stats.pages_crawled} pages, found {self.stats.items_found} items...")

            print(f"\n✓ Crawling complete: {self.stats.pages_crawled} pages")
            print(f"   Total items found: {self.stats.items_found}")

            # Check all found items
            await self.check_all_items(session)

    async def crawl_page(self, session: aiohttp.ClientSession, url: str):
        """Crawl a single page and extract links and images."""
        self.visited_pages.add(url)

        response, html, error = await fetch_url(session, url, method='GET')

        if error or not response:
            return

        # Skip if not HTML
        content_type = response.headers.get('Content-Type', '')
        if 'text/html' not in content_type.lower():
            return

        if should_skip_binary(content_type):
            return

        if not html:
            return

        # Extract links and images
        links, images = extract_links_and_images(html, url)

        # Store found links
        for link in links:
            if link not in self.found_items:
                self.stats.items_found += 1
            self.found_items[link].append((url, 'link'))

            # Add same-domain links to crawl queue
            if is_same_domain(link, self.base_domain) and link not in self.visited_pages:
                if link not in self.to_crawl:
                    self.to_crawl.append(link)

        # Store found images
        for image in images:
            if image not in self.found_items:
                self.stats.items_found += 1
            self.found_items[image].append((url, 'image'))

    async def check_all_items(self, session: aiohttp.ClientSession):
        """Check all found URLs (links and images)."""
        print(f"\n🔗 Checking {len(self.found_items)} unique items...\n")

        tasks = []
        for url, sources in self.found_items.items():
            for source_page, item_type in sources:
                tasks.append(self.check_item(session, url, source_page, item_type))

        # Use tqdm if available
        if TQDM_AVAILABLE:
            for coro in tqdm(asyncio.as_completed(tasks), total=len(tasks), desc="Checking"):
                await coro
        else:
            # Show progress every N items
            for i, coro in enumerate(asyncio.as_completed(tasks), 1):
                await coro
                if i % 50 == 0:
                    print(f"   Checked {i}/{len(tasks)} items...")

        print(f"\n✓ Check complete: {self.stats.items_checked} items checked")
        print(f"   Broken: {self.stats.broken_count}")
        print(f"   OK: {self.stats.items_checked - self.stats.broken_count}")

    async def check_item(
        self,
        session: aiohttp.ClientSession,
        url: str,
        source_page: str,
        item_type: str
    ):
        """Check a single item (link or image)."""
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

    def write_csv(self, filename: str = OUTPUT_FILE):
        """Write results to CSV file."""
        print(f"\n📄 Writing results to {filename}...")

        with open(filename, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow([
                'found_on_page',
                'discovered_url',
                'item_type',
                'status_code',
                'status_text',
                'content_type',
                'final_url',
                'error'
            ])

            for result in self.results:
                writer.writerow([
                    result.found_on_page,
                    result.discovered_url,
                    result.item_type,
                    result.status_code if result.status_code else '',
                    result.status_text,
                    result.content_type,
                    result.final_url,
                    result.error
                ])

        print(f"✓ Results written to {filename}")

    def print_summary(self):
        """Print final summary."""
        elapsed = time.time() - self.stats.start_time
        print(f"\n{'='*60}")
        print(f"SUMMARY")
        print(f"{'='*60}")
        print(f"Pages crawled:     {self.stats.pages_crawled}")
        print(f"Items found:       {self.stats.items_found}")
        print(f"Items checked:     {self.stats.items_checked}")
        print(f"Broken items:      {self.stats.broken_count}")
        print(f"OK items:          {self.stats.items_checked - self.stats.broken_count}")
        print(f"Time elapsed:      {elapsed:.1f}s")
        print(f"{'='*60}\n")


# ============================================================================
# MAIN ENTRY POINT
# ============================================================================

def main():
    parser = argparse.ArgumentParser(
        description='Crawl a website and check for broken links and images.',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python link_checker.py https://example.com
  python link_checker.py https://example.com --max-pages 500
  python link_checker.py https://example.com --concurrency 20

Output:
  Creates results.csv with all findings.
        """
    )
    parser.add_argument(
        'url',
        help='Root URL to start crawling (e.g., https://example.com)'
    )
    parser.add_argument(
        '--max-pages',
        type=int,
        default=MAX_PAGES,
        help=f'Maximum pages to crawl (default: {MAX_PAGES})'
    )
    parser.add_argument(
        '--concurrency',
        type=int,
        default=CONCURRENT_REQUESTS,
        help=f'Concurrent requests (default: {CONCURRENT_REQUESTS})'
    )
    parser.add_argument(
        '--output',
        default=OUTPUT_FILE,
        help=f'Output CSV filename (default: {OUTPUT_FILE})'
    )

    args = parser.parse_args()

    # Validate URL
    if not is_valid_url(args.url):
        print(f"ERROR: Invalid URL: {args.url}")
        print("URL must start with http:// or https://")
        sys.exit(1)

    # Update global config
    global CONCURRENT_REQUESTS
    CONCURRENT_REQUESTS = args.concurrency

    # Run crawler
    crawler = WebCrawler(args.url, max_pages=args.max_pages)

    try:
        asyncio.run(crawler.crawl())
        crawler.write_csv(args.output)
        crawler.print_summary()
    except KeyboardInterrupt:
        print("\n\n⚠ Crawl interrupted by user")
        print(f"Partial results: {crawler.stats.pages_crawled} pages crawled")

        # Still write partial results
        if crawler.results:
            crawler.write_csv(args.output)
            print(f"Partial results saved to {args.output}")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ Error during crawl: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == '__main__':
    main()
