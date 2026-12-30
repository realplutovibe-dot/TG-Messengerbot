import base64
import logging
import os
from pathlib import Path
from typing import Optional

import aiohttp

logger = logging.getLogger(__name__)


class GitHubDataSync:
    """Syncs a local SQLite database file to/from a separate GitHub data repository."""

    def __init__(
        self,
        db_path: str,
        repo: Optional[str] = None,
        token: Optional[str] = None,
        branch: Optional[str] = None,
        remote_path: Optional[str] = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.repo = (repo or os.getenv("DATA_GITHUB_REPO", "")).strip()
        self.token = (token or os.getenv("DATA_GITHUB_TOKEN", "")).strip()
        self.branch = (branch or os.getenv("DATA_GITHUB_BRANCH", "main")).strip()
        self.remote_path = (remote_path or os.getenv("DATA_GITHUB_PATH", "data/bot_data.db")).strip("/")

    @property
    def enabled(self) -> bool:
        return bool(self.repo and self.token)

    def _api_url(self) -> str:
        return f"https://api.github.com/repos/{self.repo}/contents/{self.remote_path}"

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    async def restore_db(self) -> bool:
        """Fetch database from the separate GitHub data repo on startup/restart."""
        if not self.enabled:
            logger.info("GitHub data sync disabled (DATA_GITHUB_REPO or DATA_GITHUB_TOKEN missing).")
            return False

        params = {"ref": self.branch}
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(self._api_url(), headers=self._headers(), params=params) as resp:
                    if resp.status == 404:
                        logger.info("No remote DB backup found yet at %s/%s.", self.repo, self.remote_path)
                        return False
                    if resp.status != 200:
                        body = await resp.text()
                        logger.warning("GitHub restore failed (%s): %s", resp.status, body[:300])
                        return False

                    payload = await resp.json()
                    content_b64 = payload.get("content", "")
                    if not content_b64:
                        return False

                    raw_bytes = base64.b64decode(content_b64)
                    self.db_path.parent.mkdir(parents=True, exist_ok=True)
                    self.db_path.write_bytes(raw_bytes)
                    logger.info("Restored DB from %s (%s bytes).", self.repo, len(raw_bytes))
                    return True
        except Exception as exc:
            logger.error("GitHub restore error: %s", exc)
            return False

    async def push_db(self, commit_message: str = "chore: sync bot_data.db") -> bool:
        """Upload current local SQLite database to the separate GitHub data repo."""
        if not self.enabled or not self.db_path.exists():
            return False

        raw_bytes = self.db_path.read_bytes()
        encoded = base64.b64encode(raw_bytes).decode("ascii")

        try:
            async with aiohttp.ClientSession() as session:
                sha: Optional[str] = None
                async with session.get(
                    self._api_url(),
                    headers=self._headers(),
                    params={"ref": self.branch},
                ) as get_resp:
                    if get_resp.status == 200:
                        existing = await get_resp.json()
                        sha = existing.get("sha")

                data: dict[str, object] = {
                    "message": commit_message,
                    "content": encoded,
                    "branch": self.branch,
                }
                if sha:
                    data["sha"] = sha

                async with session.put(self._api_url(), headers=self._headers(), json=data) as put_resp:
                    if put_resp.status in (200, 201):
                        logger.info("Synced DB to %s/%s.", self.repo, self.remote_path)
                        return True
                    body = await put_resp.text()
                    logger.warning("GitHub push failed (%s): %s", put_resp.status, body[:300])
                    return False
        except Exception as exc:
            logger.error("GitHub push error: %s", exc)
            return False
