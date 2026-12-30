import asyncio
import logging
import os
import sqlite3
import time
from datetime import datetime
from typing import Optional

from aiogram import Bot, Dispatcher, F
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder

from github_sync import GitHubDataSync
from hosting import start_hosting_server

# ──────────────────────────────────────────
# CONFIGURATION
# ──────────────────────────────────────────
BOT_TOKEN = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
PORT = int(os.getenv("PORT", "10000"))
DB_PATH = os.getenv("DB_PATH", "bot_data.db")
SYNC_INTERVAL_SEC = int(os.getenv("SYNC_INTERVAL_SEC", "300"))

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

github_sync = GitHubDataSync(db_path=DB_PATH)
_last_status_edit: dict[int, float] = {}


# ──────────────────────────────────────────
# UI HELPERS (STYLED BUTTONS, RICH FALLBACK, RETRY-AFTER)
# ──────────────────────────────────────────
def styled_button(
    text: str,
    callback_data: str,
    style: Optional[str] = None,
) -> InlineKeyboardButton:
    """Create an inline button with native style when supported by aiogram/Bot API."""
    kwargs: dict[str, object] = {"text": text, "callback_data": callback_data}
    if style in ("primary", "success", "danger"):
        try:
            return InlineKeyboardButton(style=style, **kwargs)  # type: ignore[arg-type]
        except TypeError:
            pass
    return InlineKeyboardButton(**kwargs)  # type: ignore[arg-type]


async def safe_call_with_retry(coro_factory, max_retries: int = 3):
    for attempt in range(max_retries):
        try:
            return await coro_factory()
        except TelegramRetryAfter as exc:
            if attempt == max_retries - 1:
                raise
            await asyncio.sleep(exc.retry_after + 0.5)


async def send_rich_or_html(
    bot: Bot,
    chat_id: int,
    html_text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    rich_blocks: Optional[list[dict]] = None,
) -> Message:
    """Try Bot API 10.1+ sendRichMessage when blocks are provided; fall back to HTML."""
    if rich_blocks and hasattr(bot, "session"):
        payload = {
            "chat_id": chat_id,
            "rich_message": {"blocks": rich_blocks},
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup.model_dump(exclude_none=True)
        try:
            raw_result = await safe_call_with_retry(
                lambda: bot.session.make_request(bot, method_name="sendRichMessage", data=payload)  # type: ignore[attr-defined]
            )
            if isinstance(raw_result, Message):
                return raw_result
        except Exception:
            logger.debug("sendRichMessage unavailable/rejected; falling back to HTML.")

    return await safe_call_with_retry(
        lambda: bot.send_message(
            chat_id=chat_id,
            text=html_text,
            reply_markup=reply_markup,
            parse_mode=ParseMode.HTML,
        )
    )


async def throttled_edit_status(
    message: Message,
    text: str,
    min_interval: float = 1.2,
) -> None:
    now = time.monotonic()
    last = _last_status_edit.get(message.chat.id, 0.0)
    if now - last < min_interval:
        return
    _last_status_edit[message.chat.id] = now
    try:
        await message.edit_text(text, parse_mode=ParseMode.HTML)
    except TelegramRetryAfter as exc:
        await asyncio.sleep(exc.retry_after + 0.3)
    except TelegramBadRequest:
        pass


# ──────────────────────────────────────────
# DATABASE SETUP (SQLite)
# ──────────────────────────────────────────
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            full_name TEXT,
            last_contact TEXT
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            sender TEXT,
            text TEXT,
            timestamp TEXT,
            FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS relay_map (
            admin_msg_id INTEGER PRIMARY KEY,
            user_id INTEGER
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS chats (
            chat_id INTEGER PRIMARY KEY,
            title TEXT,
            chat_type TEXT
        )
    """)
    conn.commit()
    conn.close()


def db_upsert_user(user_id: int, username: Optional[str], full_name: str):
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT INTO users (user_id, username, full_name, last_contact)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(user_id) DO UPDATE SET
            username=excluded.username,
            full_name=excluded.full_name,
            last_contact=excluded.last_contact
    """, (user_id, username or "", full_name, now))
    conn.commit()
    conn.close()


def db_log_message(user_id: int, sender: str, text: str):
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT INTO messages (user_id, sender, text, timestamp) VALUES (?, ?, ?, ?)",
        (user_id, sender, text, now),
    )
    conn.commit()
    conn.close()


def db_save_relay(admin_msg_id: int, user_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT OR REPLACE INTO relay_map (admin_msg_id, user_id) VALUES (?, ?)",
        (admin_msg_id, user_id),
    )
    conn.commit()
    conn.close()


def db_get_relay_user(admin_msg_id: int) -> Optional[int]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id FROM relay_map WHERE admin_msg_id = ?", (admin_msg_id,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else None


def db_get_users():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id, username, full_name, last_contact FROM users ORDER BY last_contact DESC")
    rows = c.fetchall()
    conn.close()
    return rows


def db_get_user(user_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id, username, full_name, last_contact FROM users WHERE user_id = ?", (user_id,))
    row = c.fetchone()
    conn.close()
    return row


def db_get_user_messages(user_id: int, limit: int = 15):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "SELECT sender, text, timestamp FROM messages WHERE user_id = ? ORDER BY id DESC LIMIT ?",
        (user_id, limit),
    )
    rows = c.fetchall()
    conn.close()
    return list(reversed(rows))


def db_delete_user_chat(user_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM messages WHERE user_id = ?", (user_id,))
    c.execute("DELETE FROM users WHERE user_id = ?", (user_id,))
    c.execute("DELETE FROM relay_map WHERE user_id = ?", (user_id,))
    conn.commit()
    conn.close()


def db_upsert_chat(chat_id: int, title: str, chat_type: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT INTO chats (chat_id, title, chat_type)
        VALUES (?, ?, ?)
        ON CONFLICT(chat_id) DO UPDATE SET
            title=excluded.title,
            chat_type=excluded.chat_type
    """, (chat_id, title, chat_type))
    conn.commit()
    conn.close()


def db_remove_chat(chat_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM chats WHERE chat_id = ?", (chat_id,))
    conn.commit()
    conn.close()


def db_get_chats():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT chat_id, title, chat_type FROM chats ORDER BY title ASC")
    rows = c.fetchall()
    conn.close()
    return rows


# ──────────────────────────────────────────
# FSM STATES
# ──────────────────────────────────────────
class AdminStates(StatesGroup):
    replying_to_user = State()
    sending_to_chat = State()


# ──────────────────────────────────────────
# KEYBOARDS
# ──────────────────────────────────────────
def main_menu_kb() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.add(styled_button("👥 Users Contacted", "menu:users", style="primary"))
    builder.add(styled_button("📢 Send to Group / Channel", "menu:chats", style="success"))
    builder.add(styled_button("💾 Sync DB Now", "menu:sync", style="primary"))
    builder.adjust(1, 1, 1)
    return builder.as_markup()


def back_to_menu_kb() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.add(styled_button("⬅️ Back to Menu", "menu:home", style="primary"))
    return builder.as_markup()


# ──────────────────────────────────────────
# BOT & DISPATCHER
# ──────────────────────────────────────────
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher(storage=MemoryStorage())


# ──────────────────────────────────────────
# TRACK GROUPS / CHANNELS WHERE BOT IS ADDED
# ──────────────────────────────────────────
@dp.my_chat_member()
async def on_my_chat_member(event: ChatMemberUpdated):
    chat = event.chat
    if chat.type not in ("group", "supergroup", "channel"):
        return
    new_status = event.new_chat_member.status
    if new_status in ("administrator", "member"):
        db_upsert_chat(chat.id, chat.title or str(chat.id), chat.type)
        await github_sync.push_db("chore: save chat membership")
    elif new_status in ("left", "kicked"):
        db_remove_chat(chat.id)
        await github_sync.push_db("chore: remove chat membership")


# ──────────────────────────────────────────
# ADMIN START & MAIN MENU
# ──────────────────────────────────────────
@dp.message(CommandStart(), F.from_user.id == ADMIN_ID)
async def admin_start(message: Message, state: FSMContext):
    await state.clear()
    sync_label = "Enabled" if github_sync.enabled else "Local only"
    rich_blocks = [
        {"type": "heading", "text": "Admin Control Panel"},
        {"type": "blockquote", "text": f"Relay & anonymous broadcast console • Storage: {sync_label}"},
        {
            "type": "table",
            "is_compact": True,
            "cells": [
                [{"text": "Users"}, {"text": str(len(db_get_users()))}],
                [{"text": "Chats"}, {"text": str(len(db_get_chats()))}],
            ],
        },
    ]
    html = (
        "<b>🛠 Admin Control Panel</b>\n"
        f"<blockquote>Relay &amp; anonymous broadcast console • Storage: <code>{sync_label}</code></blockquote>\n"
        f"👥 Users: <code>{len(db_get_users())}</code> | 📢 Chats: <code>{len(db_get_chats())}</code>"
    )
    await send_rich_or_html(bot, message.chat.id, html, reply_markup=main_menu_kb(), rich_blocks=rich_blocks)


@dp.callback_query(F.data == "menu:home", F.from_user.id == ADMIN_ID)
async def cb_menu_home(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text(
        "<b>🛠 Admin Control Panel</b>\n<blockquote>Choose an action below:</blockquote>",
        reply_markup=main_menu_kb(),
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data == "menu:sync", F.from_user.id == ADMIN_ID)
async def cb_menu_sync(callback: CallbackQuery):
    status_msg = await callback.message.answer("⏳ <i>Syncing database to GitHub...</i>", parse_mode=ParseMode.HTML)
    await throttled_edit_status(status_msg, "📦 <i>Uploading SQLite snapshot...</i>")
    ok = await github_sync.push_db("chore: manual admin DB sync")
    result_text = "✅ <b>Database synced to GitHub.</b>" if ok else "⚠️ <b>Sync skipped or failed (check logs).</b>"
    await status_msg.edit_text(result_text, parse_mode=ParseMode.HTML)
    await callback.answer()


# ──────────────────────────────────────────
# USERS CONTACTED MENU
# ──────────────────────────────────────────
@dp.callback_query(F.data == "menu:users", F.from_user.id == ADMIN_ID)
async def cb_users_list(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    users = db_get_users()
    if not users:
        await callback.message.edit_text(
            "📭 <b>No users have contacted you yet.</b>",
            reply_markup=back_to_menu_kb(),
            parse_mode=ParseMode.HTML,
        )
        await callback.answer()
        return

    builder = InlineKeyboardBuilder()
    for user_id, username, full_name, _ in users:
        label = f"👤 {full_name}" + (f" (@{username})" if username else "")
        builder.add(styled_button(label, f"user:view:{user_id}", style="primary"))
    builder.adjust(1)
    builder.row(styled_button("⬅️ Back to Menu", "menu:home", style="primary"))

    await callback.message.edit_text(
        f"<b>👥 Users Contacted</b> <code>({len(users)})</code>\n<blockquote>Select a user to inspect history or reply:</blockquote>",
        reply_markup=builder.as_markup(),
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("user:view:"), F.from_user.id == ADMIN_ID)
async def cb_user_view(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    user_id = int(callback.data.split(":")[2])
    user = db_get_user(user_id)
    if not user:
        await callback.answer("User not found.", show_alert=True)
        return

    _, username, full_name, last_contact = user
    msgs = db_get_user_messages(user_id, limit=15)

    lines = [
        f"<b>👤 {full_name}</b>" + (f" (@{username})" if username else ""),
        f"<blockquote>ID: <code>{user_id}</code> • Last: <code>{last_contact}</code></blockquote>",
    ]
    if not msgs:
        lines.append("<i>No messages saved.</i>")
    else:
        for sender, text, ts in msgs:
            prefix = "📩 <b>User</b>" if sender == "user" else "📤 <b>You</b>"
            lines.append(f"{prefix} <code>({ts})</code>:\n{text}")

    builder = InlineKeyboardBuilder()
    builder.row(styled_button("✉️ Reply / Message User", f"user:reply:{user_id}", style="success"))
    builder.row(styled_button("🗑 Delete Chat & User", f"user:del:{user_id}", style="danger"))
    builder.row(styled_button("⬅️ Back to Users", "menu:users", style="primary"))

    await callback.message.edit_text(
        "\n\n".join(lines)[:4000],
        reply_markup=builder.as_markup(),
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("user:reply:"), F.from_user.id == ADMIN_ID)
async def cb_user_reply_prompt(callback: CallbackQuery, state: FSMContext):
    user_id = int(callback.data.split(":")[2])
    await state.set_state(AdminStates.replying_to_user)
    await state.update_data(target_user_id=user_id)
    await callback.message.answer(
        f"✍️ Send the message for user <code>{user_id}</code>.\n<blockquote>Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("user:del:"), F.from_user.id == ADMIN_ID)
async def cb_user_delete(callback: CallbackQuery):
    user_id = int(callback.data.split(":")[2])
    db_delete_user_chat(user_id)
    await github_sync.push_db(f"chore: delete user chat {user_id}")
    await callback.answer("Chat deleted.", show_alert=True)

    users = db_get_users()
    if not users:
        await callback.message.edit_text(
            "📭 <b>No users have contacted you yet.</b>",
            reply_markup=back_to_menu_kb(),
            parse_mode=ParseMode.HTML,
        )
        return

    builder = InlineKeyboardBuilder()
    for uid, un, fn, _ in users:
        builder.add(styled_button(f"👤 {fn}" + (f" (@{un})" if un else ""), f"user:view:{uid}", style="primary"))
    builder.adjust(1)
    builder.row(styled_button("⬅️ Back to Menu", "menu:home", style="primary"))

    await callback.message.edit_text(
        f"<b>👥 Users Contacted</b> <code>({len(users)})</code>",
        reply_markup=builder.as_markup(),
        parse_mode=ParseMode.HTML,
    )


# ──────────────────────────────────────────
# SEND TO GROUP / CHANNEL MENU
# ──────────────────────────────────────────
@dp.callback_query(F.data == "menu:chats", F.from_user.id == ADMIN_ID)
async def cb_chats_list(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    chats = db_get_chats()
    if not chats:
        await callback.message.edit_text(
            "<b>📢 No groups or channels saved yet.</b>\n"
            "<blockquote>Add this bot as an admin to your group or channel to register it.</blockquote>",
            reply_markup=back_to_menu_kb(),
            parse_mode=ParseMode.HTML,
        )
        await callback.answer()
        return

    builder = InlineKeyboardBuilder()
    for chat_id, title, chat_type in chats:
        icon = "📢" if chat_type == "channel" else "👥"
        builder.add(styled_button(f"{icon} {title}", f"chat:send:{chat_id}", style="success"))
    builder.adjust(1)
    builder.row(styled_button("⬅️ Back to Menu", "menu:home", style="primary"))

    await callback.message.edit_text(
        "<b>📢 Anonymous Broadcast Target</b>\n<blockquote>Select a group or channel:</blockquote>",
        reply_markup=builder.as_markup(),
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("chat:send:"), F.from_user.id == ADMIN_ID)
async def cb_chat_send_prompt(callback: CallbackQuery, state: FSMContext):
    chat_id = int(callback.data.split(":")[2])
    await state.set_state(AdminStates.sending_to_chat)
    await state.update_data(target_chat_id=chat_id)
    await callback.message.answer(
        f"✍️ Send the message to post anonymously to <code>{chat_id}</code>.\n<blockquote>Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


# ──────────────────────────────────────────
# CANCEL COMMAND
# ──────────────────────────────────────────
@dp.message(Command("cancel"), F.from_user.id == ADMIN_ID)
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("❌ <b>Action cancelled.</b>", reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)


# ──────────────────────────────────────────
# ADMIN STATE HANDLERS (REPLY / BROADCAST)
# ──────────────────────────────────────────
@dp.message(AdminStates.replying_to_user, F.from_user.id == ADMIN_ID)
async def handle_admin_reply_state(message: Message, state: FSMContext):
    data = await state.get_data()
    target_user_id = data["target_user_id"]
    status = await message.answer("⏳ <i>Delivering reply...</i>", parse_mode=ParseMode.HTML)
    try:
        await safe_call_with_retry(
            lambda: bot.copy_message(
                chat_id=target_user_id,
                from_chat_id=message.chat.id,
                message_id=message.message_id,
            )
        )
        text_log = message.text or message.caption or "[Media/Attachment]"
        db_log_message(target_user_id, "admin", text_log)
        await github_sync.push_db(f"chore: log reply to {target_user_id}")
        await status.edit_text("✅ <b>Message sent to user.</b>", parse_mode=ParseMode.HTML)
        await message.answer("<b>🛠 Admin Control Panel</b>", reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    except Exception as e:
        await status.edit_text(f"❌ Failed to send: <code>{e}</code>", parse_mode=ParseMode.HTML)
    await state.clear()


@dp.message(AdminStates.sending_to_chat, F.from_user.id == ADMIN_ID)
async def handle_admin_chat_send_state(message: Message, state: FSMContext):
    data = await state.get_data()
    target_chat_id = data["target_chat_id"]
    status = await message.answer("⏳ <i>Posting anonymously...</i>", parse_mode=ParseMode.HTML)
    try:
        await safe_call_with_retry(
            lambda: bot.copy_message(
                chat_id=target_chat_id,
                from_chat_id=message.chat.id,
                message_id=message.message_id,
            )
        )
        await status.edit_text("✅ <b>Posted anonymously to group/channel.</b>", parse_mode=ParseMode.HTML)
        await message.answer("<b>🛠 Admin Control Panel</b>", reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    except Exception as e:
        await status.edit_text(f"❌ Failed to post: <code>{e}</code>", parse_mode=ParseMode.HTML)
    await state.clear()


# ──────────────────────────────────────────
# DIRECT SWIPE-TO-REPLY TO FORWARDED MESSAGE
# ──────────────────────────────────────────
@dp.message(F.chat.type == "private", F.from_user.id == ADMIN_ID, F.reply_to_message)
async def handle_admin_direct_reply(message: Message):
    target_user_id = db_get_relay_user(message.reply_to_message.message_id)
    if not target_user_id:
        await message.reply("⚠️ Could not find the original user for this message.")
        return
    try:
        await safe_call_with_retry(
            lambda: bot.copy_message(
                chat_id=target_user_id,
                from_chat_id=message.chat.id,
                message_id=message.message_id,
            )
        )
        text_log = message.text or message.caption or "[Media/Attachment]"
        db_log_message(target_user_id, "admin", text_log)
        await github_sync.push_db(f"chore: log direct reply to {target_user_id}")
        await message.reply("✅ Reply delivered.")
    except Exception as e:
        await message.reply(f"❌ Failed to send reply: {e}")


# ──────────────────────────────────────────
# NORMAL USER -> BOT -> ADMIN RELAY
# ──────────────────────────────────────────
@dp.message(CommandStart(), F.from_user.id != ADMIN_ID)
async def user_start(message: Message):
    user = message.from_user
    db_upsert_user(user.id, user.username, user.full_name)
    await message.answer("👋 Send your message here and I will reply as soon as possible.")


@dp.message(F.chat.type == "private", F.from_user.id != ADMIN_ID)
async def user_to_admin(message: Message):
    user = message.from_user
    db_upsert_user(user.id, user.username, user.full_name)
    text_log = message.text or message.caption or "[Media/Attachment]"
    db_log_message(user.id, "user", text_log)

    forwarded = await safe_call_with_retry(lambda: message.forward(chat_id=ADMIN_ID))
    db_save_relay(forwarded.message_id, user.id)

    username_str = f"@{user.username}" if user.username else "No username"
    builder = InlineKeyboardBuilder()
    builder.row(
        styled_button("📜 History", f"user:view:{user.id}", style="primary"),
        styled_button("✉️ Reply", f"user:reply:{user.id}", style="success"),
    )
    info_msg = await safe_call_with_retry(
        lambda: bot.send_message(
            chat_id=ADMIN_ID,
            text=(
                f"📩 <b>New message from:</b> {user.full_name} ({username_str})\n"
                f"🆔 <code>{user.id}</code>\n"
                f"<blockquote>Swipe-reply above or click Reply.</blockquote>"
            ),
            reply_markup=builder.as_markup(),
            parse_mode=ParseMode.HTML,
        )
    )
    db_save_relay(info_msg.message_id, user.id)
    await github_sync.push_db(f"chore: log incoming message from {user.id}")


# ──────────────────────────────────────────
# PERIODIC GITHUB BACKUP LOOP
# ──────────────────────────────────────────
async def periodic_sync_loop():
    if not github_sync.enabled:
        return
    while True:
        await asyncio.sleep(SYNC_INTERVAL_SEC)
        await github_sync.push_db("chore: periodic DB backup")


# ──────────────────────────────────────────
# MAIN
# ──────────────────────────────────────────
async def main():
    await github_sync.restore_db()
    init_db()
    runner = await start_hosting_server(PORT)
    sync_task = asyncio.create_task(periodic_sync_loop())

    try:
        await bot.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(bot)
    finally:
        sync_task.cancel()
        await github_sync.push_db("chore: shutdown DB backup")
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
