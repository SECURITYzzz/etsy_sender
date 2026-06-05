# Etsy Message Sender

[Русская версия](README.ru.md)

Automated message sender for [Etsy](https://www.etsy.com/) shops. Supports multiple accounts with proxy rotation, captcha solving, and two operating modes — pair and single.

## Features

- Multi-account support via cookie rotation
- Proxy rotation with automatic exclusion of banned proxies
- Datadome cookie bypass
- reCAPTCHA v2 solving via NextCaptcha
- Pair mode — two accounts work in tandem: the first sends the opening message, the second replies
- Single mode — each account operates independently; conversation is deleted after sending
- Message placeholders — `SELLERPARSE`, `LISTING` are replaced with shop data at runtime
- Detailed logging via loguru

## Project Structure

```
etsy_sender/
├── main.py               # Entry point
├── settings.py           # Configuration loading
├── etsy_sender.py        # Core logic: sending, captcha, proxy handling
├── fingerprint.py        # Browser fingerprint emulation
├── functions.py          # Utility functions
├── headers.py            # HTTP headers templates
├── datadome.py           # Datadome bypass data
└── config/               # User data folder (created automatically)
    ├── cookies/           # Account cookie files (.txt or .json)
    ├── proxies.txt        # Proxy list (one per line)
    ├── shops.txt          # Target shop names
    ├── settings.txt       # Runtime settings (delays, API keys, etc.)
    ├── first_message.txt  # Template for the first message
    └── second_message.txt # Template for the second message (pair mode only)
```

## Installation

```bash
git clone <repo-url>
cd etsy_sender
python -m venv venv
source venv/bin/activate     # macOS / Linux
venv\Scripts\activate        # Windows
pip install -r requirements.txt
```

## Usage

```bash
python main.py
```

### Message Placeholders

Use these in message templates to insert shop data:

| Placeholder   | Value                               |
|---------------|-------------------------------------|
| `SELLERPARSE` | Target shop name                    |
| `LISTING`     | Path of the shop's first listing    |
| `NEXTMSG`     | Splits message into multiple parts  |

Placeholders are optional — only the ones present in the template will be fetched.

### Configuration — `config/settings.txt`

| Key                        | Type  | Default | Description                           |
|----------------------------|-------|---------|---------------------------------------|
| `hold`                     | float | `2.0`   | Base delay between messages (seconds) |
| `long_hold`                | float | `60.0`  | Delay after a 404 error (seconds)     |
| `max_messages_per_account` | int   | `10`    | Maximum conversations per account     |
| `nextcaptcha_api_key`      | str   | `""`    | API key for NextCaptcha               |
