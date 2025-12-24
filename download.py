"""
District Court Judgments Scraper for India

This scraper downloads court orders and judgments from the eCourts India district court
portal (services.ecourts.gov.in) using date-based search.

Hierarchy: State > District > Court Complex

Reliability features:
- Retry logic with exponential backoff
- Session refresh on errors
- Progress checkpointing for resume
- Rate limiting to avoid overwhelming the server
"""
import argparse
import json
import logging
import os
import random
import re
import sys
import threading
import time
import traceback
import uuid
import warnings
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, List, Dict, Generator, Tuple
from dataclasses import dataclass, field

import requests
import urllib3
from bs4 import BeautifulSoup
from tqdm import tqdm

from src.captcha_solver.main import get_text

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
warnings.filterwarnings("ignore")

# Retry configuration
MAX_RETRIES = 5
BASE_DELAY = 2  # seconds
MAX_DELAY = 60  # seconds
REQUEST_DELAY = 0.5  # delay between requests to be gentle on server

# Configure logging
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setLevel(logging.INFO)
handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logger.addHandler(handler)

# Constants
ROOT_URL = "https://services.ecourts.gov.in"
BASE_PATH = "/ecourtindia_v6/"
OUTPUT_DIR = Path("./data")
CAPTCHA_TMP_DIR = Path("./captcha-tmp")
CAPTCHA_FAILURES_DIR = Path("./captcha-failures")

# Create directories
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
CAPTCHA_TMP_DIR.mkdir(parents=True, exist_ok=True)
CAPTCHA_FAILURES_DIR.mkdir(parents=True, exist_ok=True)

# Session management
NO_CAPTCHA_BATCH_SIZE = 25
lock = threading.Lock()

# Progress tracking file
PROGRESS_FILE = Path("./scraper_progress.json")


def retry_with_backoff(max_retries: int = MAX_RETRIES, base_delay: float = BASE_DELAY):
    """Decorator for retry logic with exponential backoff."""
    def decorator(func):
        def wrapper(*args, **kwargs):
            last_exception = None
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except (requests.RequestException, requests.Timeout, 
                        ConnectionError, json.JSONDecodeError) as e:
                    last_exception = e
                    if attempt < max_retries - 1:
                        # Exponential backoff with jitter
                        delay = min(base_delay * (2 ** attempt) + random.uniform(0, 1), MAX_DELAY)
                        logger.warning(f"Attempt {attempt + 1}/{max_retries} failed: {e}. Retrying in {delay:.1f}s...")
                        time.sleep(delay)
                    else:
                        logger.error(f"All {max_retries} attempts failed for {func.__name__}")
                except Exception as e:
                    # For unexpected errors, log and re-raise
                    logger.error(f"Unexpected error in {func.__name__}: {e}")
                    raise
            raise last_exception
        return wrapper
    return decorator


def save_progress(progress: Dict):
    """Save scraping progress to file for resume capability."""
    with open(PROGRESS_FILE, "w") as f:
        json.dump(progress, f, indent=2)


def load_progress() -> Dict:
    """Load scraping progress from file."""
    if PROGRESS_FILE.exists():
        with open(PROGRESS_FILE) as f:
            return json.load(f)
    return {"completed_tasks": [], "failed_tasks": []}


def clear_failed_pdf_metadata(data_dir: Path) -> int:
    """Clear metadata files where PDF download failed, allowing retry.
    
    Returns:
        Number of metadata files cleared
    """
    cleared = 0
    for json_file in data_dir.rglob("*.json"):
        try:
            with open(json_file) as f:
                metadata = json.load(f)
            
            # Check if this is a failed download
            if metadata.get("pdf_downloaded") is False:
                # Delete the metadata file so it will be retried
                json_file.unlink()
                cleared += 1
                logger.debug(f"Cleared failed metadata: {json_file}")
        except Exception as e:
            logger.debug(f"Error reading {json_file}: {e}")
    
    return cleared


def load_state_codes() -> Dict[str, str]:
    """Load state codes from JSON file."""
    state_file = Path(__file__).parent / "state-codes.json"
    with open(state_file) as f:
        return json.load(f)


STATE_CODES = load_state_codes()


@dataclass
class CourtTask:
    """Represents a scraping task for a specific court complex and date range."""
    state_code: str
    state_name: str
    district_code: str
    district_name: str
    complex_code: str
    complex_name: str
    from_date: str
    to_date: str
    
    @property
    def id(self) -> str:
        return f"{self.state_code}_{self.district_code}_{self.complex_code}_{self.from_date}_{self.to_date}"
    
    def __str__(self):
        return f"Task({self.complex_name}, {self.from_date} to {self.to_date})"


class DistrictCourtScraper:
    """Scraper for district court judgments from eCourts India.
    
    Features robust error handling for unreliable government servers:
    - Retry with exponential backoff
    - Session refresh on errors
    - Detection of "something wrong" errors
    - Rate limiting
    """
    
    def __init__(self, task: CourtTask):
        self.task = task
        self.root_url = ROOT_URL
        self.base_path = BASE_PATH
        
        # Session cookies
        self.session_id = None
        self.ecourts_token = None
        self.app_token = None
        
        # API endpoints
        self.fill_district_url = f"{self.root_url}{self.base_path}?p=casestatus/fillDistrict"
        self.fill_complex_url = f"{self.root_url}{self.base_path}?p=casestatus/fillcomplex"
        self.set_data_url = f"{self.root_url}{self.base_path}?p=casestatus/set_data"
        self.get_captcha_url = f"{self.root_url}{self.base_path}?p=casestatus/getCaptcha"
        self.search_order_date_url = f"{self.root_url}{self.base_path}?p=courtorder/submitOrderDate"
        self.view_pdf_url = f"{self.root_url}{self.base_path}?p=home/display_pdf"
        
        # Error counters for adaptive behavior
        self.consecutive_errors = 0
        self.max_consecutive_errors = 10
        
        self.session = requests.Session()
        self.session.verify = False
        
        # Configure session with retries at transport level
        adapter = requests.adapters.HTTPAdapter(
            max_retries=requests.adapters.Retry(
                total=3,
                backoff_factor=1,
                status_forcelist=[500, 502, 503, 504]
            )
        )
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
    
    def init_session(self):
        """Initialize a new session by visiting the main page."""
        url = f"{self.root_url}{self.base_path}?p=courtorder/index"
        response = self.session.get(url, headers=self._get_headers(), timeout=30)
        
        # Extract cookies
        self.session_id = self.session.cookies.get("PHPSESSID")
        self.ecourts_token = self.session.cookies.get("JSESSION")
        
        # Extract app_token from page
        soup = BeautifulSoup(response.text, "html.parser")
        app_token_input = soup.find("input", {"name": "app_token"})
        if app_token_input:
            self.app_token = app_token_input.get("value")
        
        logger.debug(f"Session initialized: PHPSESSID={self.session_id[:8] if self.session_id else None}...")
    
    def set_court_complex(self):
        """Set the court complex for the search."""
        # First, set the state
        payload = {
            "state_code": self.task.state_code,
            "app_token": self.app_token or "",
            "ajax_req": "true"
        }
        
        # Get districts
        response = self.session.post(
            self.fill_district_url,
            data=payload,
            headers=self._get_headers(),
            timeout=30
        )
        self._update_app_token(response)
        
        # Get court complexes
        payload = {
            "state_code": self.task.state_code,
            "dist_code": self.task.district_code,
            "app_token": self.app_token or "",
            "ajax_req": "true"
        }
        response = self.session.post(
            self.fill_complex_url,
            data=payload,
            headers=self._get_headers(),
            timeout=30
        )
        self._update_app_token(response)
        
        # Set the court complex
        payload = {
            "state_code": self.task.state_code,
            "dist_code": self.task.district_code,
            "court_complex_code": self.task.complex_code,
            "app_token": self.app_token or "",
            "ajax_req": "true"
        }
        response = self.session.post(
            self.set_data_url,
            data=payload,
            headers=self._get_headers(),
            timeout=30
        )
        self._update_app_token(response)
        
        logger.debug(f"Court complex set: {self.task.complex_name}")
    
    def get_captcha_image(self) -> str:
        """Get a fresh CAPTCHA image and return the path."""
        payload = {
            "ajax_req": "true",
            "app_token": self.app_token or ""
        }
        response = self.session.post(
            self.get_captcha_url,
            data=payload,
            headers=self._get_headers(),
            timeout=30
        )
        self._update_app_token(response)
        
        res_json = response.json()
        # API returns 'div_captcha' not 'captcha_image'
        captcha_html = res_json.get("div_captcha") or res_json.get("captcha_image", "")
        if captcha_html:
            # Extract image URL from HTML
            soup = BeautifulSoup(captcha_html, "html.parser")
            img_tag = soup.find("img", {"id": "captcha_image"}) or soup.find("img")
            if img_tag and img_tag.get("src"):
                img_url = self.root_url + img_tag["src"]
                
                # Download the image
                img_response = self.session.get(img_url, timeout=30)
                unique_id = uuid.uuid4().hex[:8]
                captcha_path = CAPTCHA_TMP_DIR / f"captcha_{unique_id}.png"
                with open(captcha_path, "wb") as f:
                    f.write(img_response.content)
                return str(captcha_path)
        
        raise ValueError("Could not get CAPTCHA image")
    
    def solve_captcha(self, retries: int = 0) -> str:
        """Solve the CAPTCHA and return the solution."""
        if retries > 10:
            raise ValueError("Failed to solve captcha after 10 retries")
        
        captcha_path = self.get_captcha_image()
        captcha_text = get_text(captcha_path)
        captcha_text = captcha_text.strip()
        
        # Clean up
        Path(captcha_path).unlink(missing_ok=True)
        
        # CAPTCHA should be 5-6 alphanumeric characters
        if len(captcha_text) < 5 or len(captcha_text) > 6:
            logger.debug(f"CAPTCHA length mismatch: got '{captcha_text}' ({len(captcha_text)} chars), retrying...")
            return self.solve_captcha(retries + 1)
        
        return captcha_text
    
    def search_by_order_date(self, from_date: str, to_date: str, order_type: str = "B", 
                              captcha_retries: int = 0) -> List[Dict]:
        """
        Search for orders by date range with retry logic.
        
        Args:
            from_date: Start date in DD-MM-YYYY format
            to_date: End date in DD-MM-YYYY format
            order_type: "O" for Interim Orders, "F" for Final Orders, "B" for Both
            captcha_retries: Internal counter for CAPTCHA retry attempts
        """
        if captcha_retries > 5:
            logger.error("Too many CAPTCHA failures, giving up on this search")
            return []
        
        try:
            captcha_solution = self.solve_captcha()
        except Exception as e:
            logger.warning(f"CAPTCHA solving failed: {e}")
            time.sleep(2)
            return self.search_by_order_date(from_date, to_date, order_type, captcha_retries + 1)
        
        # Parse court complex code (format: complex@courts@flag)
        court_complex_parts = self.task.complex_code.split("@")
        court_complex = court_complex_parts[0] if len(court_complex_parts) > 0 else ""
        court_complex_arr = court_complex_parts[1] if len(court_complex_parts) > 1 else ""
        
        payload = {
            "from_date": from_date,
            "to_date": to_date,
            "fradorderdt": order_type,  # "O" interim, "F" final, "B" both
            "order_date_captcha_code": captcha_solution,
            "state_code": self.task.state_code,
            "dist_code": self.task.district_code,
            "court_complex": court_complex,
            "court_complex_arr": court_complex_arr,
            "est_code": "",
            "app_token": self.app_token or "",
            "ajax_req": "true"
        }
        
        try:
            response = self.session.post(
                self.search_order_date_url,
                data=payload,
                headers=self._get_headers(),
                timeout=90  # Longer timeout for search
            )
            self._update_app_token(response)
            
            # Check for server error
            if self._check_for_server_error(response):
                logger.warning("Server error during search, retrying...")
                time.sleep(3)
                self._reset_session_on_error()
                return self.search_by_order_date(from_date, to_date, order_type, captcha_retries + 1)
            
            res_json = response.json()
            
        except requests.Timeout:
            logger.warning("Search request timed out, retrying...")
            time.sleep(5)
            return self.search_by_order_date(from_date, to_date, order_type, captcha_retries + 1)
        except json.JSONDecodeError:
            logger.error(f"Failed to parse search response: {response.text[:500]}")
            return []
        except Exception as e:
            logger.error(f"Search request failed: {e}")
            return []
        
        # Check for captcha error (may be in different fields)
        error_msg = res_json.get("errormsg") or res_json.get("error") or ""
        if "captcha" in str(error_msg).lower() or "invalid" in str(error_msg).lower():
            logger.warning(f"Invalid CAPTCHA (attempt {captcha_retries + 1}/5), retrying...")
            time.sleep(1)
            return self.search_by_order_date(from_date, to_date, order_type, captcha_retries + 1)
        
        # Check for other errors
        if res_json.get("errormsg"):
            logger.warning(f"Search error: {res_json['errormsg']}")
            return []
        
        # Parse results (field is 'court_dt_data' for order date search)
        results = []
        results_html = res_json.get("court_dt_data") or res_json.get("res") or ""
        if results_html:
            soup = BeautifulSoup(results_html, "html.parser")
            
            # Find all result rows
            rows = soup.find_all("tr")
            for row in rows:
                try:
                    result = self._parse_result_row(row)
                    if result:
                        results.append(result)
                except Exception as e:
                    logger.debug(f"Error parsing row: {e}")
        
        self._on_success()  # Reset error counter on successful search
        return results
    
    def _parse_result_row(self, row) -> Optional[Dict]:
        """Parse a single result row from the search results."""
        cells = row.find_all("td")
        if len(cells) < 3:
            return None
        
        # Extract case details
        result = {
            "sr_no": cells[0].get_text(strip=True) if len(cells) > 0 else "",
            "case_details": cells[1].get_text(strip=True) if len(cells) > 1 else "",
        }
        
        # Look for PDF links (elements with displayPdf onclick)
        pdf_elements = row.find_all(onclick=re.compile(r"displayPdf"))
        
        pdf_links = []
        for elem in pdf_elements:
            onclick = elem.get("onclick", "")
            params = self._extract_pdf_params(onclick)
            if params:
                pdf_links.append(params)
        
        result["pdf_links"] = pdf_links
        
        # Only return if we have at least one PDF link
        if pdf_links:
            return result
        
        return None
    
    def _extract_pdf_params(self, onclick: str) -> Optional[Dict]:
        """Extract PDF parameters from onclick attribute."""
        # Pattern: displayPdf('normal_v', 'case_val', 'court_code', 'filename', 'appFlag')
        match = re.search(r"displayPdf\('([^']*)',\s*'([^']*)',\s*'([^']*)',\s*'([^']*)',\s*'([^']*)'\)", onclick)
        if match:
            return {
                "normal_v": match.group(1),
                "case_val": match.group(2),
                "court_code": match.group(3),
                "filename": match.group(4),
                "appFlag": match.group(5)
            }
        return None
    
    def download_pdf(self, pdf_params: Dict, output_path: Path, max_retries: int = 3) -> Tuple[bool, str]:
        """Download a PDF file with retry logic.
        
        Returns:
            Tuple of (success: bool, error_message: str)
        """
        if output_path.exists():
            logger.debug(f"PDF already exists: {output_path}")
            return False, "already_exists"
        
        for attempt in range(max_retries):
            try:
                # Add delay between requests to be gentle on server
                time.sleep(REQUEST_DELAY + random.uniform(0, 0.5))
                
                # Wait if we've had errors
                self._wait_with_backoff()
                
                payload = {
                    "normal_v": pdf_params.get("normal_v", ""),
                    "case_val": pdf_params.get("case_val", ""),
                    "court_code": pdf_params.get("court_code", ""),
                    "filename": pdf_params.get("filename", ""),
                    "appFlag": pdf_params.get("appFlag", ""),
                    "app_token": self.app_token or "",
                    "ajax_req": "true"
                }
                
                response = self.session.post(
                    self.view_pdf_url,
                    data=payload,
                    headers=self._get_headers(),
                    timeout=60
                )
                self._update_app_token(response)
                
                # Check for server error (the "something wrong" popup)
                if self._check_for_server_error(response):
                    self._reset_session_on_error()
                    if attempt < max_retries - 1:
                        logger.warning(f"Server error on PDF download, attempt {attempt + 1}/{max_retries}")
                        continue
                    return False, "server_error"
                
                res_json = response.json()
                
                # Check for error in response
                if "errormsg" in res_json:
                    error_msg = res_json["errormsg"]
                    logger.warning(f"PDF API error: {error_msg}")
                    if "session" in error_msg.lower() or "expired" in error_msg.lower():
                        self._reset_session_on_error()
                        if attempt < max_retries - 1:
                            continue
                    return False, f"api_error: {error_msg}"
                
                if "order" in res_json:
                    pdf_url = self.root_url + "/" + self.base_path + res_json["order"]
                    pdf_response = self.session.get(pdf_url, timeout=90)
                    
                    # Check response is actually PDF
                    content_type = pdf_response.headers.get('content-type', '')
                    content = pdf_response.content
                    
                    if len(content) == 0:
                        logger.warning(f"Empty PDF response")
                        return False, "empty_response"
                    
                    # Check if response is HTML error page instead of PDF
                    if b'<!DOCTYPE' in content[:100] or b'<html' in content[:100]:
                        logger.warning("Got HTML instead of PDF - server error")
                        self._reset_session_on_error()
                        if attempt < max_retries - 1:
                            continue
                        return False, "html_instead_of_pdf"
                    
                    # Success! Save the PDF
                    output_path.parent.mkdir(parents=True, exist_ok=True)
                    with open(output_path, "wb") as f:
                        f.write(content)
                    
                    self._on_success()
                    logger.debug(f"Downloaded: {output_path} ({len(content)} bytes)")
                    return True, "success"
                else:
                    logger.warning(f"No pdf_path in response: {list(res_json.keys())}")
                    return False, "no_pdf_path"
                    
            except requests.Timeout:
                logger.warning(f"Timeout downloading PDF, attempt {attempt + 1}/{max_retries}")
                self._reset_session_on_error()
                if attempt < max_retries - 1:
                    time.sleep(5)
                    continue
                return False, "timeout"
                
            except requests.RequestException as e:
                logger.warning(f"Request error: {e}, attempt {attempt + 1}/{max_retries}")
                self._reset_session_on_error()
                if attempt < max_retries - 1:
                    time.sleep(5)
                    continue
                return False, f"request_error: {e}"
                
            except json.JSONDecodeError:
                logger.warning(f"Invalid JSON response, attempt {attempt + 1}/{max_retries}")
                self._reset_session_on_error()
                if attempt < max_retries - 1:
                    continue
                return False, "json_decode_error"
                
            except Exception as e:
                logger.error(f"Unexpected error downloading PDF: {e}")
                return False, f"unexpected: {e}"
        
        return False, "max_retries_exceeded"
    
    def _update_app_token(self, response):
        """Update app_token from response if present."""
        try:
            res_json = response.json()
            if "app_token" in res_json:
                self.app_token = res_json["app_token"]
        except:
            pass
    
    def _check_for_server_error(self, response) -> bool:
        """Check if response indicates server error like 'There is something wrong'."""
        try:
            text = response.text.lower()
            res_json = response.json() if response.headers.get('content-type', '').startswith('application/json') else {}
            
            # Check for common error patterns
            error_patterns = [
                "something wrong",
                "server error",
                "try again",
                "session expired",
                "invalid session",
                "timeout",
                "service unavailable"
            ]
            
            for pattern in error_patterns:
                if pattern in text:
                    logger.warning(f"Server error detected: '{pattern}'")
                    return True
            
            # Check JSON error responses
            if res_json.get("errormsg") or res_json.get("error"):
                error_msg = res_json.get("errormsg") or res_json.get("error")
                if "captcha" not in str(error_msg).lower():  # Captcha errors handled separately
                    logger.warning(f"API error: {error_msg}")
                    return True
                    
        except Exception:
            pass
        
        return False
    
    def _wait_with_backoff(self):
        """Wait with exponential backoff based on consecutive errors."""
        if self.consecutive_errors > 0:
            delay = min(BASE_DELAY * (2 ** (self.consecutive_errors - 1)), MAX_DELAY)
            delay += random.uniform(0, 2)  # Add jitter
            logger.info(f"Backing off for {delay:.1f}s due to {self.consecutive_errors} consecutive errors")
            time.sleep(delay)
    
    def _reset_session_on_error(self):
        """Reset session when too many errors occur."""
        self.consecutive_errors += 1
        
        if self.consecutive_errors >= 3:
            logger.warning(f"Too many errors ({self.consecutive_errors}), refreshing session...")
            time.sleep(5)  # Give server a break
            self.init_session()
            self.set_court_complex()
            # Don't reset counter here - let success reset it
    
    def _on_success(self):
        """Called on successful operation to reset error counters."""
        self.consecutive_errors = 0
    
    def _get_headers(self) -> Dict:
        """Get request headers."""
        return {
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "en-US,en;q=0.9",
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Origin": self.root_url,
            "Referer": f"{self.root_url}{self.base_path}?p=courtorder/index",
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
            "X-Requested-With": "XMLHttpRequest",
        }
    
    def download(self) -> Dict[str, int]:
        """Execute the download task and return statistics.
        
        Returns:
            Dict with 'downloaded', 'skipped', 'failed' counts
        """
        stats = {"downloaded": 0, "skipped": 0, "failed": 0, "errors": []}
        
        logger.info(f"Starting task: {self.task}")
        
        try:
            # Initialize session
            self.init_session()
            
            # Set court complex
            self.set_court_complex()
        except Exception as e:
            logger.error(f"Failed to initialize session: {e}")
            stats["errors"].append(f"init_failed: {e}")
            return stats
        
        # Convert dates to DD-MM-YYYY format
        from_dt = datetime.strptime(self.task.from_date, "%Y-%m-%d")
        to_dt = datetime.strptime(self.task.to_date, "%Y-%m-%d")
        from_date = from_dt.strftime("%d-%m-%Y")
        to_date = to_dt.strftime("%d-%m-%Y")
        
        # Search for orders with retry
        results = []
        for search_attempt in range(3):
            try:
                results = self.search_by_order_date(from_date, to_date)
                break
            except Exception as e:
                logger.warning(f"Search failed (attempt {search_attempt + 1}/3): {e}")
                if search_attempt < 2:
                    time.sleep(5)
                    self.init_session()
                    self.set_court_complex()
        
        logger.info(f"Found {len(results)} results for {self.task}")
        
        if not results:
            return stats
        
        session_downloads = 0  # Track downloads in current session
        
        for result in tqdm(results, desc=f"Downloading {self.task.complex_name}", leave=False):
            # Check if we've hit too many consecutive errors
            if self.consecutive_errors >= self.max_consecutive_errors:
                logger.error(f"Too many consecutive errors ({self.consecutive_errors}), aborting task")
                stats["errors"].append("max_consecutive_errors")
                break
            
            # Generate output path
            # Sanitize names for filesystem
            state_name = self._sanitize_filename(self.task.state_name)
            district_name = self._sanitize_filename(self.task.district_name)
            complex_name = self._sanitize_filename(self.task.complex_name)
            base_dir = OUTPUT_DIR / "district" / state_name / district_name / complex_name
            
            # Download all PDF links found
            pdf_links = result.get("pdf_links", [])
            sr_no = self._sanitize_filename(result.get('sr_no', 'unknown'))
            
            for idx, pdf_params in enumerate(pdf_links):
                pdf_filename = f"{sr_no}_doc{idx+1}.pdf"
                pdf_path = base_dir / pdf_filename
                metadata_path = pdf_path.with_suffix(".json")
                
                # Check if already processed
                already_processed, was_downloaded = self._is_already_processed(metadata_path)
                
                if already_processed:
                    if was_downloaded:
                        stats["skipped"] += 1
                    else:
                        stats["skipped"] += 1
                        logger.debug(f"Skipping previously failed: {pdf_filename}")
                    continue
                
                # Try to download
                success, error = self.download_pdf(pdf_params, pdf_path)
                
                # ALWAYS save metadata, whether download succeeded or failed
                self._save_metadata(
                    result, pdf_path, "document",
                    downloaded=success,
                    error=error if not success else ""
                )
                
                if success:
                    stats["downloaded"] += 1
                    session_downloads += 1
                else:
                    stats["failed"] += 1
                    if error not in ["already_exists"]:
                        stats["errors"].append(f"{pdf_filename}: {error}")
                
                # Refresh session periodically
                if session_downloads >= NO_CAPTCHA_BATCH_SIZE:
                    logger.info(f"Refreshing session after {session_downloads} downloads")
                    time.sleep(2)
                    try:
                        self.init_session()
                        self.set_court_complex()
                        session_downloads = 0
                    except Exception as e:
                        logger.warning(f"Session refresh failed: {e}")
        
        logger.info(f"Task completed: {stats['downloaded']} downloaded, {stats['skipped']} skipped, {stats['failed']} failed")
        return stats
    
    def _sanitize_filename(self, name: str) -> str:
        """Sanitize a string for use as filename/directory name."""
        if not name:
            return "unknown"
        # Replace problematic characters
        sanitized = re.sub(r'[<>:"/\\|?*]', '_', name)
        sanitized = re.sub(r'\s+', ' ', sanitized).strip()
        # Limit length
        return sanitized[:100] if len(sanitized) > 100 else sanitized
    
    def _save_metadata(self, result: Dict, pdf_path: Path, doc_type: str = "",
                       downloaded: bool = True, error: str = ""):
        """Save metadata JSON alongside the PDF (or where the PDF would be).
        
        Args:
            result: Search result dict with case details
            pdf_path: Path where PDF is/would be saved
            doc_type: Type of document (order/judgment)
            downloaded: Whether PDF was successfully downloaded
            error: Error message if download failed
        """
        metadata = {
            "state_code": self.task.state_code,
            "state_name": self.task.state_name,
            "district_code": self.task.district_code,
            "district_name": self.task.district_name,
            "complex_code": self.task.complex_code,
            "complex_name": self.task.complex_name,
            "search_from_date": self.task.from_date,
            "search_to_date": self.task.to_date,
            "case_details": result.get("case_details", ""),
            "sr_no": result.get("sr_no", ""),
            "doc_type": doc_type,
            "pdf_downloaded": downloaded,
            "download_error": error if not downloaded else "",
            "created_at": datetime.now().isoformat(),
            # Store the PDF params so we can retry later if needed
            "pdf_params": result.get(f"{doc_type}_link") if doc_type else None
        }
        
        # Ensure directory exists
        pdf_path.parent.mkdir(parents=True, exist_ok=True)
        
        metadata_path = pdf_path.with_suffix(".json")
        with open(metadata_path, "w") as f:
            json.dump(metadata, f, indent=2)
    
    def _is_already_processed(self, metadata_path: Path) -> Tuple[bool, bool]:
        """Check if this case was already processed and if PDF was downloaded.
        
        Returns:
            Tuple of (already_processed: bool, pdf_downloaded: bool)
        """
        if not metadata_path.exists():
            return False, False
        
        try:
            with open(metadata_path) as f:
                metadata = json.load(f)
            return True, metadata.get("pdf_downloaded", False)
        except Exception:
            return False, False


class CourtHierarchyDiscovery:
    """Discover all states, districts, and court complexes."""
    
    def __init__(self):
        self.root_url = ROOT_URL
        self.base_path = BASE_PATH
        self.session = requests.Session()
        self.session.verify = False
        self.app_token = None
    
    def init_session(self):
        """Initialize session and get app_token."""
        for attempt in range(3):
            try:
                url = f"{self.root_url}{self.base_path}?p=courtorder/index"
                response = self.session.get(url, timeout=30)
                
                soup = BeautifulSoup(response.text, "html.parser")
                app_token_input = soup.find("input", {"name": "app_token"})
                if app_token_input:
                    self.app_token = app_token_input.get("value")
                    return
            except Exception as e:
                logger.warning(f"Session init attempt {attempt+1}/3 failed: {e}")
                if attempt < 2:
                    time.sleep(2 ** attempt)
    
    def get_districts(self, state_code: str) -> List[Dict]:
        """Get all districts for a state."""
        for attempt in range(3):
            try:
                time.sleep(0.5)  # Rate limit
                payload = {
                    "state_code": state_code,
                    "app_token": self.app_token or "",
                    "ajax_req": "true"
                }
                
                response = self.session.post(
                    f"{self.root_url}{self.base_path}?p=casestatus/fillDistrict",
                    data=payload,
                    timeout=30
                )
                
                res_json = response.json()
                if "app_token" in res_json:
                    self.app_token = res_json["app_token"]
                
                districts = []
                # API returns 'dist_list' not 'district'
                dist_html = res_json.get("dist_list") or res_json.get("district", "")
                if dist_html:
                    soup = BeautifulSoup(dist_html, "html.parser")
                    options = soup.find_all("option")
                    for opt in options:
                        value = opt.get("value", "").strip()
                        if value and value != "":
                            districts.append({
                                "code": value,
                                "name": opt.get_text(strip=True)
                            })
                return districts
            except Exception as e:
                logger.warning(f"Attempt {attempt+1}/3 failed getting districts for state {state_code}: {e}")
                if attempt < 2:
                    time.sleep(2 ** attempt)  # Backoff: 1s, 2s
                    self.init_session()  # Refresh session
                else:
                    logger.error(f"Failed to get districts for state {state_code}")
                    return []
    
    def get_court_complexes(self, state_code: str, district_code: str) -> List[Dict]:
        """Get all court complexes for a district."""
        for attempt in range(3):
            try:
                time.sleep(0.5)  # Rate limit
                payload = {
                    "state_code": state_code,
                    "dist_code": district_code,
                    "app_token": self.app_token or "",
                    "ajax_req": "true"
                }
                
                response = self.session.post(
                    f"{self.root_url}{self.base_path}?p=casestatus/fillcomplex",
                    data=payload,
                    timeout=30
                )
                
                res_json = response.json()
                if "app_token" in res_json:
                    self.app_token = res_json["app_token"]
                
                complexes = []
                # API may return 'complex_list' or 'complex'
                complex_html = res_json.get("complex_list") or res_json.get("complex", "")
                if complex_html:
                    soup = BeautifulSoup(complex_html, "html.parser")
                    options = soup.find_all("option")
                    for opt in options:
                        value = opt.get("value", "").strip()
                        if value and value != "":
                            complexes.append({
                                "code": value,
                                "name": opt.get_text(strip=True)
                            })
                return complexes
            except Exception as e:
                logger.warning(f"Attempt {attempt+1}/3 failed getting complexes: {e}")
                if attempt < 2:
                    time.sleep(2 ** attempt)
                    self.init_session()
                else:
                    logger.error(f"Failed to get court complexes for {state_code}/{district_code}")
                    return []
    
    def discover_all(self, output_file: str = "court-hierarchy.json") -> Dict:
        """Discover the complete court hierarchy with incremental saves."""
        self.init_session()
        
        # Load existing progress if any
        hierarchy = {}
        if os.path.exists(output_file):
            try:
                with open(output_file, "r") as f:
                    hierarchy = json.load(f)
                logger.info(f"Resuming from existing {output_file} with {len(hierarchy)} states")
            except:
                pass
        
        for state_code, state_name in tqdm(STATE_CODES.items(), desc="Discovering states"):
            # Skip if already fully discovered (has districts with complexes)
            if state_code in hierarchy:
                existing = hierarchy[state_code]
                if existing.get("districts") and any(
                    d.get("complexes") for d in existing["districts"].values()
                ):
                    continue
            
            hierarchy[state_code] = {
                "name": state_name,
                "districts": {}
            }
            
            districts = self.get_districts(state_code)
            
            for district in tqdm(districts, desc=f"Districts in {state_name}", leave=False):
                hierarchy[state_code]["districts"][district["code"]] = {
                    "name": district["name"],
                    "complexes": {}
                }
                
                complexes = self.get_court_complexes(state_code, district["code"])
                for complex in complexes:
                    hierarchy[state_code]["districts"][district["code"]]["complexes"][complex["code"]] = complex["name"]
            
            # Save after each state
            with open(output_file, "w") as f:
                json.dump(hierarchy, f, indent=2)
        
        return hierarchy


def generate_tasks(
    state_codes: Optional[List[str]] = None,
    start_date: str = None,
    end_date: str = None,
    day_step: int = 1,
    hierarchy: Dict = None
) -> Generator[CourtTask, None, None]:
    """Generate tasks for all court complexes in the specified date range."""
    
    if not start_date or not end_date:
        raise ValueError("Both start_date and end_date are required")
    
    if hierarchy is None:
        # Load from file or discover
        hierarchy_file = Path(__file__).parent / "court-hierarchy.json"
        if hierarchy_file.exists():
            with open(hierarchy_file) as f:
                hierarchy = json.load(f)
        else:
            logger.info("Discovering court hierarchy...")
            discovery = CourtHierarchyDiscovery()
            hierarchy = discovery.discover_all()
            with open(hierarchy_file, "w") as f:
                json.dump(hierarchy, f, indent=2)
    
    # Filter states if specified
    if state_codes:
        states = {k: v for k, v in hierarchy.items() if k in state_codes}
    else:
        states = hierarchy
    
    # Generate date ranges
    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")
    
    current_dt = start_dt
    while current_dt <= end_dt:
        range_end = min(current_dt + timedelta(days=day_step - 1), end_dt)
        from_date = current_dt.strftime("%Y-%m-%d")
        to_date = range_end.strftime("%Y-%m-%d")
        
        # Generate tasks for each court complex
        for state_code, state_data in states.items():
            state_name = state_data["name"]
            for district_code, district_data in state_data.get("districts", {}).items():
                district_name = district_data["name"]
                for complex_code, complex_name in district_data.get("complexes", {}).items():
                    yield CourtTask(
                        state_code=state_code,
                        state_name=state_name,
                        district_code=district_code,
                        district_name=district_name,
                        complex_code=complex_code,
                        complex_name=complex_name,
                        from_date=from_date,
                        to_date=to_date
                    )
        
        current_dt = range_end + timedelta(days=1)


def process_task(task: CourtTask) -> Dict[str, int]:
    """Process a single task with error handling."""
    try:
        scraper = DistrictCourtScraper(task)
        return scraper.download()
    except Exception as e:
        logger.error(f"Error processing task {task}: {e}")
        traceback.print_exc()
        return {"downloaded": 0, "skipped": 0, "failed": 0, "errors": [str(e)]}


def run(
    state_codes: Optional[List[str]] = None,
    start_date: str = None,
    end_date: str = None,
    day_step: int = 1,
    max_workers: int = 1,
    resume: bool = True
):
    """Run the scraper with progress tracking and resume capability.
    
    Args:
        state_codes: List of state codes to process (None for all)
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format
        day_step: Number of days per task
        max_workers: Number of parallel workers (not used yet, for future)
        resume: Whether to skip already completed tasks
    """
    if not start_date or not end_date:
        print("ERROR: Both --start_date and --end_date are required")
        return
    
    print(f"Downloading district court judgments: {start_date} to {end_date}")
    
    # Load progress for resume capability
    progress = load_progress() if resume else {"completed_tasks": [], "failed_tasks": []}
    completed_task_ids = set(progress.get("completed_tasks", []))
    
    if completed_task_ids:
        print(f"Resuming: {len(completed_task_ids)} tasks already completed")
    
    # Generate tasks
    all_tasks = list(generate_tasks(state_codes, start_date, end_date, day_step))
    print(f"Generated {len(all_tasks)} total tasks")
    
    # Filter out completed tasks
    tasks = [t for t in all_tasks if t.id not in completed_task_ids]
    print(f"Tasks remaining: {len(tasks)}")
    
    if not tasks:
        print("No tasks to process")
        return
    
    # Statistics
    total_stats = {"downloaded": 0, "skipped": 0, "failed": 0}
    failed_tasks = progress.get("failed_tasks", [])
    
    try:
        for task in tqdm(tasks, desc="Processing tasks"):
            stats = process_task(task)
            
            total_stats["downloaded"] += stats.get("downloaded", 0)
            total_stats["skipped"] += stats.get("skipped", 0)
            total_stats["failed"] += stats.get("failed", 0)
            
            # Track completed/failed tasks for resume
            if stats.get("errors") and len(stats["errors"]) > 0:
                failed_tasks.append({
                    "task_id": task.id,
                    "errors": stats["errors"][:5]  # Keep first 5 errors
                })
            else:
                completed_task_ids.add(task.id)
            
            # Save progress periodically
            progress = {
                "completed_tasks": list(completed_task_ids),
                "failed_tasks": failed_tasks[-100:],  # Keep last 100 failures
                "last_updated": datetime.now().isoformat(),
                "stats": total_stats
            }
            save_progress(progress)
            
            # Brief pause between tasks to be gentle on server
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\n\nInterrupted! Progress saved. Re-run to resume.")
        save_progress({
            "completed_tasks": list(completed_task_ids),
            "failed_tasks": failed_tasks,
            "last_updated": datetime.now().isoformat(),
            "stats": total_stats
        })
    
    print(f"\n=== Final Statistics ===")
    print(f"Downloaded: {total_stats['downloaded']}")
    print(f"Skipped (already exists): {total_stats['skipped']}")
    print(f"Failed: {total_stats['failed']}")
    print(f"Tasks completed: {len(completed_task_ids)}/{len(all_tasks)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Download judgments from Indian District Courts",
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--state_code",
        type=str,
        help="State code to process (e.g., 10 for Gujarat)"
    )
    parser.add_argument(
        "--start_date",
        type=str,
        required=True,
        help="Start date in YYYY-MM-DD format"
    )
    parser.add_argument(
        "--end_date",
        type=str,
        required=True,
        help="End date in YYYY-MM-DD format"
    )
    parser.add_argument(
        "--day_step",
        type=int,
        default=1,
        help="Number of days per task chunk"
    )
    parser.add_argument(
        "--discover",
        action="store_true",
        help="Just discover and save the court hierarchy"
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Start fresh, don't resume from previous progress"
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry only the failed tasks from previous run"
    )
    parser.add_argument(
        "--retry-failed-pdfs",
        action="store_true",
        help="Re-attempt downloading PDFs that previously failed (clears failed metadata)"
    )
    
    args = parser.parse_args()
    
    if args.discover:
        print("Discovering court hierarchy...")
        discovery = CourtHierarchyDiscovery()
        hierarchy = discovery.discover_all()
        output_file = Path(__file__).parent / "court-hierarchy.json"
        with open(output_file, "w") as f:
            json.dump(hierarchy, f, indent=2)
        print(f"Saved to {output_file}")
    elif args.retry_failed:
        # Retry only failed tasks
        progress = load_progress()
        failed = progress.get("failed_tasks", [])
        if not failed:
            print("No failed tasks to retry")
        else:
            print(f"Retrying {len(failed)} failed tasks...")
            # Clear failed tasks and re-run
            progress["failed_tasks"] = []
            save_progress(progress)
            state_codes = [args.state_code] if args.state_code else None
            run(state_codes, args.start_date, args.end_date, args.day_step, resume=True)
    elif args.retry_failed_pdfs:
        # Find and clear metadata for failed PDF downloads
        print("Scanning for failed PDF downloads...")
        cleared = clear_failed_pdf_metadata(OUTPUT_DIR)
        print(f"Cleared {cleared} failed PDF metadata files. Re-run without --retry-failed-pdfs to retry downloads.")
    else:
        state_codes = [args.state_code] if args.state_code else None
        run(state_codes, args.start_date, args.end_date, args.day_step, resume=not args.no_resume)

