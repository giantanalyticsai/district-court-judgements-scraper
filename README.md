# Indian District Court Judgments Scraper

A scraper for downloading court orders and judgments from India's District Courts via the eCourts India portal (services.ecourts.gov.in).

## Features

- **Date-based search**: Downloads orders and judgments by order date range
- **Complete hierarchy support**: States → Districts → Court Complexes
- **CAPTCHA solving**: Uses pre-trained ONNX model for automatic CAPTCHA solving
- **S3 integration**: Optional upload to AWS S3 with tar archives
- **Resume capability**: Skips already downloaded files

## Installation

```bash
pip install -r requirements.txt
```

## Usage

### 1. Discover Court Hierarchy

First, discover all states, districts, and court complexes:

```bash
python download.py --discover --start_date 2024-01-01 --end_date 2024-01-01
```

This creates `court-hierarchy.json` with the complete court structure.

### 2. Download Judgments

Download for all courts in a date range:

```bash
python download.py --start_date 2024-01-01 --end_date 2024-01-31
```

Download for a specific state:

```bash
python download.py --state_code 10 --start_date 2024-01-01 --end_date 2024-01-31
```

State codes:
- 1: Andaman and Nicobar
- 2: Andhra Pradesh
- 10: Gujarat
- 20: Maharashtra
- 30: Tamil Nadu
- (see `state-codes.json` for complete list)

### 3. Day Step

Process in chunks to avoid session timeouts:

```bash
python download.py --start_date 2024-01-01 --end_date 2024-01-31 --day_step 7
```

## Output Structure

```
data/
└── district/
    └── {state_name}/
        └── {district_name}/
            └── {court_complex_name}/
                ├── 1_order.pdf
                ├── 1_order.json
                ├── 1_judgment.pdf
                ├── 1_judgment.json
                └── ...
```

## API Endpoints Used

| Endpoint | Purpose |
|----------|---------|
| `?p=casestatus/fillDistrict` | Get districts for a state |
| `?p=casestatus/fillcomplex` | Get court complexes for a district |
| `?p=casestatus/set_data` | Set the selected court complex |
| `?p=casestatus/getCaptcha` | Get CAPTCHA image |
| `?p=courtorder/searchByOrderDate` | Search orders by date |
| `?p=courtorder/viewpdf` | View/download PDF |

## Session Management

- Fresh session every 25 downloads to avoid CAPTCHA requirements
- Automatic token refresh on session expiry
- Retry logic for CAPTCHA failures

## Notes

- The scraper respects rate limits and includes delays
- Some courts may have limited or no data for certain date ranges
- PDF files are stored alongside JSON metadata files
- The CAPTCHA solver works for 5-character alphanumeric CAPTCHAs

## Requirements

- Python 3.8+
- Torch (for CAPTCHA solver)
- ONNX Runtime
- Requests, BeautifulSoup4, Pillow

## License

MIT License - See LICENSE file for details.

