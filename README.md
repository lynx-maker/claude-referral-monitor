# Claude 7-Day Free Trial Referral Monitor

A lightweight, asynchronous Python monitor that watches X (Twitter) for newly published `claude.ai/referral` links, filters duplicates in SQLite, optionally checks link availability passively, and sends instant alerts with inline action buttons to your private Telegram bot.

---

## Features

- **Latest-first X monitoring**: Uses the official X API v2 Recent Search endpoint (`sort_order=recency`) for `url:"claude.ai/referral" -is:retweet`, or falls back to compliant RSS/Atom/JSON feeds (`X_RSS_FEED_URLS`).
- **Smart link extraction & normalization**:
  - Extracts URLs from X API `entities.urls` and post text.
  - Resolves shortened URLs (`t.co`, `bit.ly`, etc.) passively without cookies or auto-redemption.
  - Accepts only legitimate `claude.ai/referral/...` URLs (rejects lookalike domains and `userinfo@` spoofing).
  - Strips tracking parameters (`utm_*`, `fbclid`, `gclid`, etc.) while keeping referral codes and required query parameters intact.
- **Persistent SQLite deduplication**: Stores discovered links and referral codes in SQLite (`WAL` mode) so links are never re-sent after restarts.
- **Passive status verification**: Classifies links as `Verified`, `Unverified` (e.g., behind Cloudflare), or `Expired/Invalid` (e.g., HTTP 404/410 or expired text) without ever submitting forms or redeeming offers.
- **Telegram Bot control**: Interactive commands restricted to your authorized `TELEGRAM_CHAT_ID`, plus inline `Claim Free Trial` and `View Original Post` buttons.
- **24/7 reliability**: Exponential backoff with jitter on rate limits/network errors, persistent error notifications, UTC-timestamped rotating logs, and Docker/systemd support across Windows, Linux, VPS, and Raspberry Pi.

---

## Project Structure

```text
claude-referral-monitor/
├── main.py               # Async orchestrator, polling loop, backoff & shutdown
├── x_monitor.py          # X API v2 client, RSS parser, t.co expander & link validator
├── telegram_bot.py       # Telegram command handlers & HTML alert formatter
├── database.py           # Async SQLite persistence (aiosqlite)
├── config.py             # Environment config validation & UTC logging
├── requirements.txt      # Minimal pure-Python dependencies
├── .env.example          # Environment configuration template
├── .gitignore            # Keeps .env, SQLite DBs, and logs out of Git
├── Dockerfile            # Multi-arch slim container (amd64 + arm64/Raspberry Pi)
├── docker-compose.yml    # 24/7 container setup with persistent volumes
├── tests/
│   └── test_core.py      # Automated unit tests (mocked HTTP/API/DB)
└── README.md
```

---

## 1. Create a Telegram Bot via BotFather

1. Open Telegram and search for **`@BotFather`** (verified blue checkmark).
2. Send `/newbot`.
3. Choose a display name (for example: `Claude Referral Monitor`).
4. Choose a username ending in `bot` (for example: `my_claude_ref_bot`).
5. BotFather will reply with a **Bot Token** like `1234567890:ABCdefGHIjklMNOpqrSTUvwxYZ`.
6. Save this token — you will put it in `TELEGRAM_BOT_TOKEN`.
7. Open a chat with your newly created bot and press **Start** (or send `/start`) so Telegram allows the bot to message you.

---

## 2. Get Your Telegram Chat ID

1. In Telegram, message **`@userinfobot`** or **`@RawDataBot`**.
2. Copy the numeric `Id` (for example: `987654321`).
3. Alternatively, after sending a message to your new bot, open this URL in your browser (replace `<YOUR_BOT_TOKEN>`):
   ```text
   https://api.telegram.org/bot<YOUR_BOT_TOKEN>/getUpdates
   ```
   Look for `"chat":{"id":987654321,...}`.
4. Set that number as `TELEGRAM_CHAT_ID` in `.env`. Only this chat ID can run bot commands.

---

## 3. Configure X Monitoring (Official API or Compliant Alternative)

### Option A: Official X API v2 (`X_MONITOR_MODE=api` or `auto`)

1. Sign in to the [X Developer Portal](https://developer.x.com/).
2. Create a Project and an App.
3. Generate an **App-Only Bearer Token** under **Keys and Tokens**.
4. Copy the token into `X_BEARER_TOKEN` in `.env`.

> **Cost & Pricing Note (X API v2 Pay-Per-Use):**
> X phased out its legacy free read tier for new developer accounts and now uses prepaid pay-per-use credits for `/2/tweets/search/recent` (around `$0.005` per post returned).
> To keep costs minimal:
> - Keep `X_MAX_RESULTS=10` (the API minimum).
> - Increase `POLL_INTERVAL_SECONDS` (e.g., `120` or `300`) if you want fewer checks per day.
> - Use `since_id` tracking (enabled automatically by this script) so already-seen posts are not re-fetched.

### Option B: Compliant RSS / Atom / JSON Feed Alternative (`X_MONITOR_MODE=rss`)

If you do not have paid X API credits, you can point the monitor at one or more compliant RSS, Atom, or JSON feeds (for example, an authorized RSS bridge or self-hosted feed service you operate) by setting:

```env
X_MONITOR_MODE=rss
X_RSS_FEED_URLS=https://your-feed-host.example.com/search.rss
```

The monitor automatically sends `If-None-Match` (`ETag`) and `If-Modified-Since` headers to avoid unnecessary bandwidth and CPU usage.

### Option C: Yahoo! JAPAN Realtime Search (`X_MONITOR_MODE=yahoo_realtime`)

If you want live X post discovery at `\$0` cost without X API credits, set:

```env
X_MONITOR_MODE=yahoo_realtime
YAHOO_REALTIME_URL=https://search.yahoo.co.jp/realtime/search?p=url%3Aclaude.ai%2Freferral&aq=-1&ei=UTF-8&ifr=tl_sc
MAX_POST_AGE_DAYS=1
```

This parses public X search results indexed by Yahoo! JAPAN Realtime Search (`__NEXT_DATA__`), extracts the clean `x.com` status URL and expanded `claude.ai/referral/...` link, and notifies you as new links appear.

### Option D: Zero-Cost Reddit & Hacker News Sources (`X_MONITOR_MODE=free`)

If you also want to monitor Reddit and Hacker News at `\$0` cost, set:

```env
X_MONITOR_MODE=free
FREE_SOURCES=pullpush,arctic_shift,hn
MAX_POST_AGE_DAYS=14
```

This polls public Reddit search (`PullPush` + `Arctic Shift`) and Hacker News (`Algolia`) for newly shared `claude.ai/referral` links. You can also include `yahoo_realtime` in `FREE_SOURCES`.

---

## 4. Install & Run Locally (Windows, Linux, macOS, Raspberry Pi)

**Requires Python 3.10+.**

1. Open a terminal in the project folder:
   ```bash
   cd claude-referral-monitor
   ```
2. Create and activate a virtual environment:
   - **Windows (PowerShell):**
     ```powershell
     python -m venv .venv
     .\.venv\Scripts\Activate.ps1
     ```
   - **Linux / macOS / Raspberry Pi:**
     ```bash
     python3 -m venv .venv
     source .venv/bin/activate
     ```
3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
4. Create `.env` from the template and edit it with your credentials:
   - **Windows:** `Copy-Item .env.example .env`
   - **Linux / macOS:** `cp .env.example .env`
5. Run the monitor:
   ```bash
   python main.py
   ```

---

## 5. Deploy on a VPS or Raspberry Pi Using Docker

1. Install Docker and Docker Compose on your server (Ubuntu/Debian/Raspberry Pi OS):
   ```bash
   curl -fsSL https://get.docker.com | sh
   sudo usermod -aG docker $USER
   ```
   Log out and back in so group permissions take effect.
2. Copy the project directory to your server and create `.env`:
   ```bash
   cp .env.example .env
   nano .env
   ```
3. Build and start the container in the background:
   ```bash
   docker compose up -d --build
   ```
4. View live logs:
   ```bash
   docker compose logs -f
   ```
5. Stop or update later:
   ```bash
   docker compose down
   docker compose up -d --build
   ```

---

## 5b. Deploy Free 24/7 on Render (No Credit Card Required)

The repository includes [render.yaml](render.yaml) and an optional built-in HTTP `/health` endpoint (activated automatically when `PORT` or `HEALTH_PORT` is set):

1. Push the project files to a **private GitHub repository** (make sure `.env` is NOT uploaded — `.gitignore` excludes it automatically).
2. Sign in to [Render](https://render.com/) with GitHub (no credit card required for the Free plan).
3. Click **New + -> Blueprint** (or **Web Service -> Docker**) and select your repository.
4. Set your secret environment variables in Render (`TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`; `render.yaml` pre-populates the rest including `SEED_ON_EMPTY_DB=true`).
5. **Keep it awake 24/7:** Render's free web tier sleeps after 15 minutes without inbound HTTP traffic. Create a free monitor on [UptimeRobot](https://uptimerobot.com/) or [cron-job.org](https://cron-job.org/) to ping `https://<your-service>.onrender.com/health` every **10 minutes**.
6. **Important:** Stop any local copy running on your PC so only Render polls Telegram (`getUpdates` only allows one active polling instance per bot token).

---

## 6. Auto-Restart After Server Reboot

### With Docker (Recommended)
`docker-compose.yml` sets `restart: unless-stopped`. Ensure the Docker service itself starts on boot:
```bash
sudo systemctl enable docker
```

### With Linux `systemd` (Without Docker)
Create `/etc/systemd/system/claude-referral-monitor.service`:
```ini
[Unit]
Description=Claude Referral Monitor Bot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/opt/claude-referral-monitor
ExecStart=/opt/claude-referral-monitor/.venv/bin/python /opt/claude-referral-monitor/main.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```
Enable and start it:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now claude-referral-monitor
sudo journalctl -u claude-referral-monitor -f
```

### With Windows Task Scheduler
1. Open **Task Scheduler** -> **Create Task...**
2. Under **General**, enable **Run whether user is logged on or not**.
3. Under **Triggers**, add **At startup**.
4. Under **Actions**, start a program:
   - Program/script: `C:\path\to\claude-referral-monitor\.venv\Scripts\python.exe`
   - Arguments: `main.py`
   - Start in: `C:\path\to\claude-referral-monitor`

---

## Telegram Bot Commands

| Command | Description |
| --- | --- |
| `/start` | Initialize the bot and display active configuration |
| `/status` | Show running/paused state, source mode, uptime, last check, and rate-limit status |
| `/check` | Run an immediate search right now |
| `/latest` | Show the 5 newest discovered referral links |
| `/stats` | Show total discovered, verified, unverified, expired, and 24h counts |
| `/pause` | Pause background monitoring (persisted across restarts) |
| `/resume` | Resume background monitoring |

---

## Running Automated Tests

```bash
python -m unittest discover -s tests -v
```

---

## Limitations & Disclaimers

1. **X API Access & Costs**: X no longer offers a free read tier for new developer accounts; `/2/tweets/search/recent` requires paid API credits and enforces strict rate limits. The script minimizes usage with `since_id` tracking and `max_results=10`, and provides an RSS/Atom/JSON feed alternative if you do not use the X API.
2. **Referral Availability & Eligibility**: Not every `claude.ai/referral` link found on X grants a valid 7-day trial. Claude guest passes have limited redemptions, expire quickly, require an eligible account (typically never subscribed to a paid plan), and usually require adding a payment method during signup.
3. **Passive Verification Limits**: `claude.ai` uses Cloudflare bot protection. When a passive read-only GET receives HTTP 403/503 or a challenge page, the bot intentionally marks the link as `Unverified` instead of attempting to bypass protections.
4. **No Auto-Redemption**: This tool only discovers and notifies you of public links. It never logs into Claude or redeems offers automatically.
