# Telegram Relay & Management Bot

Upload the files inside this archive to your GitHub repository, connect it to Render as a Web Service, and monitor `/health` with UptimeRobot.

## Environment Variables (Render)
- `BOT_TOKEN` — Telegram bot token from `@BotFather`
- `ADMIN_ID` — Your numeric Telegram user ID
- `DATA_GITHUB_REPO` — Separate GitHub repo for SQLite backups (e.g., `owner/bot-data`)
- `DATA_GITHUB_TOKEN` — GitHub token with Contents read/write access to the data repo
- `DATA_GITHUB_BRANCH` — Target branch (default: `main`)
- `DATA_GITHUB_PATH` — File path inside data repo (default: `data/bot_data.db`)
