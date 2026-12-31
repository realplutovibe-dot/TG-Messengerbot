import asyncio
import html
import logging
import os
import sqlite3
import time
from datetime import datetime
from typing import Optional

from aiogram import Bot, Dispatcher, F
from aiogram.enums import ChatMemberStatus, ParseMode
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

BOT_TOKEN = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
PORT = int(os.getenv("PORT", "10000"))
DB_PATH = os.getenv("DB_PATH", "bot_data.db")
SYNC_INTERVAL_SEC = int(os.getenv("SYNC_INTERVAL_SEC", "300"))

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

github_sync = GitHubDataSync(db_path=DB_PATH)
_last_status_edit: dict[int, float] = {}


def styled_button(
    text: str,
    callback_data: Optional[str] = None,
    url: Optional[str] = None,
    style: Optional[str] = None,
    icon_custom_emoji_id: Optional[str] = None,
) -> InlineKeyboardButton:
    kwargs: dict[str, object] = {"text": text}
    if url is not None:
        kwargs["url"] = url
    elif callback_data is not None:
        kwargs["callback_data"] = callback_data
    if style in ("primary", "success", "danger"):
        kwargs["style"] = style
    if icon_custom_emoji_id:
        kwargs["icon_custom_emoji_id"] = icon_custom_emoji_id
    try:
        return InlineKeyboardButton(**kwargs)
    except TypeError:
        kwargs.pop("style", None)
        kwargs.pop("icon_custom_emoji_id", None)
        return InlineKeyboardButton(**kwargs)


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
    if rich_blocks and hasattr(bot, "session"):
        payload = {"chat_id": chat_id, "rich_message": {"blocks": rich_blocks}}
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup.model_dump(exclude_none=True)
        try:
            raw_result = await safe_call_with_retry(
                lambda: bot.session.make_request(bot, method_name="sendRichMessage", data=payload)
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


async def throttled_edit_status(message: Message, text: str, min_interval: float = 1.2) -> None:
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


def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY, username TEXT, full_name TEXT, last_contact TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, sender TEXT, text TEXT, timestamp TEXT, FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE)")
    c.execute("CREATE TABLE IF NOT EXISTS relay_map (admin_msg_id INTEGER PRIMARY KEY, user_id INTEGER)")
    c.execute("CREATE TABLE IF NOT EXISTS chats (chat_id INTEGER PRIMARY KEY, title TEXT, chat_type TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS force_joins (chat_id INTEGER PRIMARY KEY, title TEXT, chat_type TEXT, invite_link TEXT)")
    conn.commit()
    conn.close()


def db_get_setting(key: str, default: str = "") -> str:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT value FROM settings WHERE key = ?", (key,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else default


def db_set_setting(key: str, value: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))
    conn.commit()
    conn.close()


def db_upsert_force_join(chat_id: int, title: str, chat_type: str, invite_link: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("INSERT INTO force_joins (chat_id, title, chat_type, invite_link) VALUES (?, ?, ?, ?) ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title, chat_type=excluded.chat_type, invite_link=excluded.invite_link", (chat_id, title, chat_type, invite_link))
    conn.commit()
    conn.close()


def db_remove_force_join(chat_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("DELETE FROM force_joins WHERE chat_id = ?", (chat_id,))
    conn.commit()
    conn.close()


def db_get_force_joins():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT chat_id, title, chat_type, invite_link FROM force_joins ORDER BY title ASC")
    rows = c.fetchall()
    conn.close()
    return rows


def db_upsert_user(user_id: int, username: Optional[str], full_name: str):
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("INSERT INTO users (user_id, username, full_name, last_contact) VALUES (?, ?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET username=excluded.username, full_name=excluded.full_name, last_contact=excluded.last_contact", (user_id, username or "", full_name, now))
    conn.commit()
    conn.close()


def db_log_message(user_id: int, sender: str, text: str):
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("INSERT INTO messages (user_id, sender, text, timestamp) VALUES (?, ?, ?, ?)", (user_id, sender, text, now))
    conn.commit()
    conn.close()


def db_save_relay(admin_msg_id: int, user_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("INSERT OR REPLACE INTO relay_map (admin_msg_id, user_id) VALUES (?, ?)", (admin_msg_id, user_id))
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
    c.execute("SELECT sender, text, timestamp FROM messages WHERE user_id = ? ORDER BY id DESC LIMIT ?", (user_id, limit))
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
    c.execute("INSERT INTO chats (chat_id, title, chat_type) VALUES (?, ?, ?) ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title, chat_type=excluded.chat_type", (chat_id, title, chat_type))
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


class AdminStates(StatesGroup):
    replying_to_user = State()
    sending_to_chat = State()
    setting_welcome = State()
    setting_auto_reply = State()
    adding_force_join_link = State()
    new_chat_target = State()


async def check_force_joins(bot_instance: Bot, user_id: int):
    required = db_get_force_joins()
    if not required:
        return []
    missing = []
    allowed = {ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR}
    for chat_id, title, chat_type, invite_link in required:
        try:
            member = await bot_instance.get_chat_member(chat_id=chat_id, user_id=user_id)
            if member.status not in allowed:
                missing.append((chat_id, title, chat_type, invite_link))
        except Exception:
            missing.append((chat_id, title, chat_type, invite_link))
    return missing


def build_force_join_keyboard(missing):
    builder = InlineKeyboardBuilder()
    for chat_id, title, chat_type, invite_link in missing:
        icon = "📢" if chat_type == "channel" else "👥"
        if invite_link:
            builder.row(styled_button(f"{icon} Join {title}", url=invite_link, style="primary"))
        else:
            builder.row(styled_button(f"{icon} {title} (ID: {chat_id})", callback_data="noop", style="primary"))
    builder.row(styled_button("✅ I Have Joined — Verify", callback_data="force:verify", style="success"))
    return builder.as_markup()


def render_welcome_message(user) -> str:
    safe_name = html.escape(user.first_name or "there")
    custom_welcome = db_get_setting("custom_welcome", "").strip()
    if custom_welcome:
        rendered = custom_welcome.replace("{name}", safe_name).replace("{full_name}", html.escape(user.full_name or safe_name))
        return "\n".join([
            f"<b>👋 Hello, {safe_name}!</b>",
            f"<blockquote>{html.escape(rendered)}</blockquote>",
            "",
            "<i>💬 Send your message whenever you are ready.</i>",
        ])
    return "\n".join([
        f"<b>👋 Hello, {safe_name}!</b>",
        "<blockquote>Welcome — you can send your message, question, or media directly in this chat.</blockquote>",
        "",
        "<b>📌 How it works</b>",
        "• Type your message below (text, photo, video, or file).",
        "• It will be delivered privately and securely.",
        "• You will receive a reply right here as soon as possible.",
        "",
        "<i>💬 Go ahead and send your message whenever you're ready.</i>",
    ])


def main_menu_kb() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.row(
        styled_button("👥 Users Contacted", callback_data="menu:users", style="primary"),
        styled_button("📢 Broadcast", callback_data="menu:chats", style="success"),
    )
    builder.row(
        styled_button("✉️ Message New User", callback_data="menu:new_chat", style="success"),
    )
    builder.row(
        styled_button("⚙️ Bot Settings", callback_data="menu:settings", style="primary"),
        styled_button("🔐 Force Join", callback_data="menu:force_join", style="primary"),
    )
    builder.row(styled_button("💾 Sync DB Now", callback_data="menu:sync", style="success"))
    return builder.as_markup()


def back_to_menu_kb() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.add(styled_button("⬅️ Back to Menu", callback_data="menu:home", style="primary"))
    return builder.as_markup()


def settings_menu_kb(notify_enabled: bool = True) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.row(styled_button("✏️ Set Custom Welcome", callback_data="cfg:set_welcome", style="primary"))
    builder.row(styled_button("🗑 Clear Welcome (Default)", callback_data="cfg:clr_welcome", style="danger"))
    builder.row(styled_button("🤖 Set Auto-Reply", callback_data="cfg:set_autoreply", style="success"))
    builder.row(styled_button("🗑 Clear Auto-Reply (None)", callback_data="cfg:clr_autoreply", style="danger"))
    notify_label = "🔔 Instant Alerts: ON" if notify_enabled else "🔕 Instant Alerts: OFF"
    builder.row(styled_button(notify_label, callback_data="cfg:toggle_notify", style="primary"))
    builder.row(styled_button("⬅️ Back to Menu", callback_data="menu:home", style="primary"))
    return builder.as_markup()


bot = Bot(token=BOT_TOKEN)
dp = Dispatcher(storage=MemoryStorage())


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
        db_remove_force_join(chat.id)
        await github_sync.push_db("chore: remove chat membership")


def admin_panel_html() -> str:
    sync_label = "Enabled" if github_sync.enabled else "Local only"
    welcome_state = "Custom" if db_get_setting("custom_welcome", "").strip() else "Default"
    auto_reply_state = "Active" if db_get_setting("auto_reply", "").strip() else "None"
    fj_count = len(db_get_force_joins())
    return "\n".join([
        "<b>🛠 Admin Control Panel</b>",
        f"<blockquote>Relay &amp; anonymous broadcast suite • Storage: <code>{sync_label}</code></blockquote>",
        "",
        "<b>📊 Overview</b>",
        f"• Users: <code>{len(db_get_users())}</code>",
        f"• Broadcast Chats: <code>{len(db_get_chats())}</code>",
        f"• Force-Join Rules: <code>{fj_count}</code>",
        f"• Welcome: <code>{welcome_state}</code> • Auto-Reply: <code>{auto_reply_state}</code>",
    ])


@dp.message(CommandStart(), F.from_user.id == ADMIN_ID)
async def admin_start(message: Message, state: FSMContext):
    await state.clear()
    sync_label = "Enabled" if github_sync.enabled else "Local only"
    rich_blocks = [
        {"type": "heading", "text": "Admin Control Panel"},
        {"type": "blockquote", "text": f"Relay & anonymous broadcast suite • Storage: {sync_label}"},
        {
            "type": "table",
            "is_compact": True,
            "cells": [
                [{"text": "Users"}, {"text": str(len(db_get_users()))}],
                [{"text": "Chats"}, {"text": str(len(db_get_chats()))}],
                [{"text": "Force-Join"}, {"text": str(len(db_get_force_joins()))}],
            ],
        },
    ]
    await send_rich_or_html(bot, message.chat.id, admin_panel_html(), reply_markup=main_menu_kb(), rich_blocks=rich_blocks)


@dp.callback_query(F.data == "noop")
async def cb_noop(callback: CallbackQuery):
    await callback.answer()


@dp.callback_query(F.data == "menu:home", F.from_user.id == ADMIN_ID)
async def cb_menu_home(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text(admin_panel_html(), reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.callback_query(F.data == "menu:sync", F.from_user.id == ADMIN_ID)
async def cb_menu_sync(callback: CallbackQuery):
    status_msg = await callback.message.answer("⏳ <i>Syncing database to GitHub...</i>", parse_mode=ParseMode.HTML)
    await throttled_edit_status(status_msg, "📦 <i>Uploading SQLite snapshot...</i>")
    ok = await github_sync.push_db("chore: manual admin DB sync")
    result_text = "✅ <b>Database synced to GitHub.</b>" if ok else "⚠️ <b>Sync skipped or failed (check logs).</b>"
    await status_msg.edit_text(result_text, parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.callback_query(F.data == "menu:settings", F.from_user.id == ADMIN_ID)
async def cb_settings_menu(callback: CallbackQuery, state: Optional[FSMContext] = None):
    if state is not None:
        await state.clear()
    welcome = db_get_setting("custom_welcome", "").strip()
    auto_reply = db_get_setting("auto_reply", "").strip()
    notify_enabled = db_get_setting("notify_enabled", "on") != "off"
    text = "\n".join([
        "<b>⚙️ Bot Messaging Settings</b>",
        "<blockquote>Supports <code>{name}</code> and <code>{full_name}</code> placeholders.</blockquote>",
        "",
        f"<b>👋 Custom Welcome:</b>\n<code>{html.escape(welcome) if welcome else 'Default (Personalized Greeting)'}</code>",
        "",
        f"<b>🤖 Auto-Reply:</b>\n<code>{html.escape(auto_reply) if auto_reply else 'None'}</code>",
        "",
        f"<b>🔔 Instant Admin Alerts:</b> <code>{'ON' if notify_enabled else 'OFF'}</code>",
    ])
    await callback.message.edit_text(text, reply_markup=settings_menu_kb(notify_enabled), parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.callback_query(F.data == "cfg:toggle_notify", F.from_user.id == ADMIN_ID)
async def cb_toggle_notify(callback: CallbackQuery, state: FSMContext):
    current = db_get_setting("notify_enabled", "on") != "off"
    next_val = "off" if current else "on"
    db_set_setting("notify_enabled", next_val)
    await github_sync.push_db(f"chore: set notify_enabled={next_val}")
    await callback.answer(f"Instant alerts {'OFF' if current else 'ON'}.", show_alert=True)
    await cb_settings_menu(callback, state)


@dp.callback_query(F.data == "cfg:set_welcome", F.from_user.id == ADMIN_ID)
async def cb_set_welcome(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.setting_welcome)
    await callback.message.answer(
        "✍️ Send the new <b>custom welcome text</b>.\n<blockquote>Use <code>{name}</code> for first name. Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data == "cfg:clr_welcome", F.from_user.id == ADMIN_ID)
async def cb_clr_welcome(callback: CallbackQuery, state: FSMContext):
    db_set_setting("custom_welcome", "")
    await github_sync.push_db("chore: clear custom welcome")
    await callback.answer("Reset to default personalized welcome.", show_alert=True)
    await cb_settings_menu(callback, state)


@dp.callback_query(F.data == "cfg:set_autoreply", F.from_user.id == ADMIN_ID)
async def cb_set_autoreply(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.setting_auto_reply)
    await callback.message.answer(
        "✍️ Send the <b>auto-reply text</b> for incoming user messages.\n<blockquote>Use <code>{name}</code> for first name. Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data == "cfg:clr_autoreply", F.from_user.id == ADMIN_ID)
async def cb_clr_autoreply(callback: CallbackQuery, state: FSMContext):
    db_set_setting("auto_reply", "")
    await github_sync.push_db("chore: clear auto-reply")
    await callback.answer("Auto-reply set to None.", show_alert=True)
    await cb_settings_menu(callback, state)


@dp.callback_query(F.data == "menu:force_join", F.from_user.id == ADMIN_ID)
async def cb_force_join_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    rules = db_get_force_joins()
    chats = db_get_chats()
    lines = [
        "<b>🔐 Force Group &amp; Channel Join</b>",
        "<blockquote>Users must join selected chats before messaging the bot.</blockquote>",
    ]
    if rules:
        lines.append("\n<b>Active Rules:</b>")
        for cid, title, ctype, link in rules:
            link_tag = f" • <a href=\"{html.escape(link)}\">Link</a>" if link else " • <i>No link</i>"
            lines.append(f"• {html.escape(title)} (<code>{cid}</code>){link_tag}")
    else:
        lines.append("\n<i>No force-join rules active.</i>")
    builder = InlineKeyboardBuilder()
    for cid, title, ctype, _ in chats:
        is_active = any(r[0] == cid for r in rules)
        if is_active:
            builder.row(styled_button(f"❌ Remove: {title}", callback_data=f"fj:rem:{cid}", style="danger"))
        else:
            builder.row(styled_button(f"➕ Require: {title}", callback_data=f"fj:add:{cid}", style="success"))
    builder.row(styled_button("⬅️ Back to Menu", callback_data="menu:home", style="primary"))
    await callback.message.edit_text("\n".join(lines)[:4000], reply_markup=builder.as_markup(), parse_mode=ParseMode.HTML, disable_web_page_preview=True)
    await callback.answer()


@dp.callback_query(F.data.startswith("fj:add:"), F.from_user.id == ADMIN_ID)
async def cb_fj_add(callback: CallbackQuery, state: FSMContext):
    chat_id = int(callback.data.split(":")[2])
    chats = {c[0]: c for c in db_get_chats()}
    chat = chats.get(chat_id)
    if not chat:
        await callback.answer("Chat not found.", show_alert=True)
        return
    _, title, ctype = chat
    await state.set_state(AdminStates.adding_force_join_link)
    await state.update_data(fj_chat_id=chat_id, fj_title=title, fj_type=ctype)
    await callback.message.answer(
        f"🔗 Send the invite link (<code>https://t.me/...</code>) for <b>{html.escape(title)}</b>.\n<blockquote>Or send <code>skip</code> to save without a link. Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("fj:rem:"), F.from_user.id == ADMIN_ID)
async def cb_fj_rem(callback: CallbackQuery, state: FSMContext):
    chat_id = int(callback.data.split(":")[2])
    db_remove_force_join(chat_id)
    await github_sync.push_db(f"chore: remove force-join {chat_id}")
    await callback.answer("Force-join rule removed.", show_alert=True)
    await cb_force_join_menu(callback, state)


@dp.callback_query(F.data == "menu:new_chat", F.from_user.id == ADMIN_ID)
async def cb_new_chat(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.new_chat_target)
    await callback.message.answer(
        "✉️ <b>Message Any User</b>\n"
        "<blockquote>Send the user's <b>numeric ID</b> (e.g. <code>123456789</code>) "
        "or <b>username</b> (e.g. <code>@username</code> or <code>username</code>).\n\n"
        "Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )
    await callback.answer()


@dp.message(AdminStates.new_chat_target, F.from_user.id == ADMIN_ID)
async def handle_new_chat_target(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if not raw:
        await message.answer("⚠️ Please send a valid user ID or username.")
        return

    target_user_id: Optional[int] = None
    target_username = ""
    target_full_name = ""

    if raw.lstrip("-").isdigit():
        target_user_id = int(raw)
        try:
            chat = await bot.get_chat(target_user_id)
            if chat.type != "private":
                await message.answer(
                    f"⚠️ <b>That ID belongs to a {chat.type}, not a user.</b>\n"
                    "<blockquote>Use the 📢 Broadcast feature for channels and groups.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
                return
            target_username = chat.username or ""
            target_full_name = chat.full_name or str(target_user_id)
        except Exception:
            target_full_name = f"User {target_user_id}"
    else:
        username = raw.lstrip("@").strip()
        if not username:
            await message.answer("⚠️ Please send a valid username.")
            return
        try:
            chat = await bot.get_chat(f"@{username}")
            if chat.type != "private":
                await message.answer(
                    f"⚠️ <b>@{html.escape(username)} is a {chat.type}, not a user.</b>\n"
                    "<blockquote>Use the 📢 Broadcast feature for channels and groups.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
                return
            target_user_id = chat.id
            target_username = chat.username or username
            target_full_name = chat.full_name or username
        except Exception as e:
            await message.answer(
                f"❌ <b>Could not resolve username.</b>\n"
                f"<blockquote>{html.escape(str(e))}</blockquote>\n"
                "<i>Make sure the username is correct and that the bot can see the user "
                "(the user must have started the bot at least once, or share a group with the bot).</i>",
                parse_mode=ParseMode.HTML,
            )
            return

    db_upsert_user(target_user_id, target_username or None, target_full_name)
    await github_sync.push_db(f"chore: add user {target_user_id} via new-chat flow")

    await state.set_state(AdminStates.replying_to_user)
    await state.update_data(target_user_id=target_user_id)

    username_display = f"@{html.escape(target_username)}" if target_username else "N/A"
    await message.answer(
        f"✅ <b>Target resolved.</b>\n"
        f"<blockquote>Name: <b>{html.escape(target_full_name)}</b>\n"
        f"ID: <code>{target_user_id}</code>\n"
        f"Username: {username_display}</blockquote>\n\n"
        "✍️ Now send the message you want to deliver (text, photo, video, file, etc.).\n"
        "<blockquote>Send /cancel to abort.</blockquote>",
        parse_mode=ParseMode.HTML,
    )


@dp.callback_query(F.data == "menu:users", F.from_user.id == ADMIN_ID)
async def cb_users_list(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    users = db_get_users()
    if not users:
        await callback.message.edit_text("📭 <b>No users have contacted you yet.</b>", reply_markup=back_to_menu_kb(), parse_mode=ParseMode.HTML)
        await callback.answer()
        return
    builder = InlineKeyboardBuilder()
    for user_id, username, full_name, _ in users:
        label = f"👤 {full_name}" + (f" (@{username})" if username else "")
        builder.add(styled_button(label, callback_data=f"user:view:{user_id}", style="primary"))
    builder.adjust(1)
    builder.row(styled_button("⬅️ Back to Menu", callback_data="menu:home", style="primary"))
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
        f"<b>👤 {html.escape(full_name)}</b>" + (f" (@{html.escape(username)})" if username else ""),
        f"<blockquote>ID: <code>{user_id}</code> • Last: <code>{last_contact}</code></blockquote>",
    ]
    if not msgs:
        lines.append("<i>No messages saved.</i>")
    else:
        for sender, text, ts in msgs:
            prefix = "📩 <b>User</b>" if sender == "user" else "📤 <b>You</b>"
            lines.append(f"{prefix} <code>({ts})</code>:\n{html.escape(text)}")
    builder = InlineKeyboardBuilder()
    builder.row(styled_button("✉️ Reply / Message User", callback_data=f"user:reply:{user_id}", style="success"))
    builder.row(styled_button("🗑 Delete Chat & User", callback_data=f"user:del:{user_id}", style="danger"))
    builder.row(styled_button("⬅️ Back to Users", callback_data="menu:users", style="primary"))
    await callback.message.edit_text("\n\n".join(lines)[:4000], reply_markup=builder.as_markup(), parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.callback_query(F.data.startswith("user:reply:"), F.from_user.id == ADMIN_ID)
async def cb_user_reply_prompt(callback: CallbackQuery, state: FSMContext):
    user_id = int(callback.data.split(":")[2])
    await state.set_state(AdminStates.replying_to_user)
    await state.update_data(target_user_id=user_id)
    await callback.message.answer(f"✍️ Send the message for user <code>{user_id}</code>.\n<blockquote>Send /cancel to abort.</blockquote>", parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.callback_query(F.data.startswith("user:del:"), F.from_user.id == ADMIN_ID)
async def cb_user_delete(callback: CallbackQuery):
    user_id = int(callback.data.split(":")[2])
    db_delete_user_chat(user_id)
    await github_sync.push_db(f"chore: delete user chat {user_id}")
    await callback.answer("Chat deleted.", show_alert=True)
    users = db_get_users()
    if not users:
        await callback.message.edit_text("📭 <b>No users have contacted you yet.</b>", reply_markup=back_to_menu_kb(), parse_mode=ParseMode.HTML)
        return
    builder = InlineKeyboardBuilder()
    for uid, un, fn, _ in users:
        builder.add(styled_button(f"👤 {fn}" + (f" (@{un})" if un else ""), callback_data=f"user:view:{uid}", style="primary"))
    builder.adjust(1)
    builder.row(styled_button("⬅️ Back to Menu", callback_data="menu:home", style="primary"))
    await callback.message.edit_text(f"<b>👥 Users Contacted</b> <code>({len(users)})</code>", reply_markup=builder.as_markup(), parse_mode=ParseMode.HTML)


@dp.callback_query(F.data == "menu:chats", F.from_user.id == ADMIN_ID)
async def cb_chats_list(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    chats = db_get_chats()
    if not chats:
        await callback.message.edit_text(
            "<b>📢 No groups or channels saved yet.</b>\n<blockquote>Add this bot as an admin to your group or channel to register it.</blockquote>",
            reply_markup=back_to_menu_kb(),
            parse_mode=ParseMode.HTML,
        )
        await callback.answer()
        return
    builder = InlineKeyboardBuilder()
    for chat_id, title, chat_type in chats:
        icon = "📢" if chat_type == "channel" else "👥"
        builder.add(styled_button(f"{icon} {title}", callback_data=f"chat:send:{chat_id}", style="success"))
    builder.adjust(1)
    builder.row(styled_button("⬅️ Back to Menu", callback_data="menu:home", style="primary"))
    await callback.message.edit_text("<b>📢 Anonymous Broadcast Target</b>\n<blockquote>Select a group or channel:</blockquote>", reply_markup=builder.as_markup(), parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.callback_query(F.data.startswith("chat:send:"), F.from_user.id == ADMIN_ID)
async def cb_chat_send_prompt(callback: CallbackQuery, state: FSMContext):
    chat_id = int(callback.data.split(":")[2])
    await state.set_state(AdminStates.sending_to_chat)
    await state.update_data(target_chat_id=chat_id)
    await callback.message.answer(f"✍️ Send the message to post anonymously to <code>{chat_id}</code>.\n<blockquote>Send /cancel to abort.</blockquote>", parse_mode=ParseMode.HTML)
    await callback.answer()


@dp.message(Command("cancel"), F.from_user.id == ADMIN_ID)
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("❌ <b>Action cancelled.</b>", reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)


@dp.message(AdminStates.setting_welcome, F.from_user.id == ADMIN_ID)
async def handle_set_welcome(message: Message, state: FSMContext):
    text = (message.text or "").strip()
    if not text:
        await message.answer("⚠️ Please send plain text for the welcome message.")
        return
    db_set_setting("custom_welcome", text)
    await github_sync.push_db("chore: update custom welcome")
    await state.clear()
    await message.answer("✅ <b>Custom welcome message saved.</b>", reply_markup=settings_menu_kb(), parse_mode=ParseMode.HTML)


@dp.message(AdminStates.setting_auto_reply, F.from_user.id == ADMIN_ID)
async def handle_set_autoreply(message: Message, state: FSMContext):
    text = (message.text or "").strip()
    if not text:
        await message.answer("⚠️ Please send plain text for the auto-reply message.")
        return
    db_set_setting("auto_reply", text)
    await github_sync.push_db("chore: update auto-reply")
    await state.clear()
    await message.answer("✅ <b>Auto-reply message saved.</b>", reply_markup=settings_menu_kb(), parse_mode=ParseMode.HTML)


@dp.message(AdminStates.adding_force_join_link, F.from_user.id == ADMIN_ID)
async def handle_force_join_link(message: Message, state: FSMContext):
    data = await state.get_data()
    chat_id = data["fj_chat_id"]
    title = data["fj_title"]
    ctype = data["fj_type"]
    raw = (message.text or "").strip()
    invite_link = "" if raw.lower() == "skip" else raw
    db_upsert_force_join(chat_id, title, ctype, invite_link)
    await github_sync.push_db(f"chore: add force-join {chat_id}")
    await state.clear()
    await message.answer(f"✅ <b>Force-join enabled for {html.escape(title)}.</b>", reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)


@dp.message(AdminStates.replying_to_user, F.from_user.id == ADMIN_ID)
async def handle_admin_reply_state(message: Message, state: FSMContext):
    data = await state.get_data()
    target_user_id = data["target_user_id"]
    status = await message.answer("⏳ <i>Delivering message...</i>", parse_mode=ParseMode.HTML)
    try:
        await safe_call_with_retry(lambda: bot.copy_message(
            chat_id=target_user_id,
            from_chat_id=message.chat.id,
            message_id=message.message_id,
        ))
        text_log = message.text or message.caption or "[Media/Attachment]"
        db_log_message(target_user_id, "admin", text_log)
        await github_sync.push_db(f"chore: log reply to {target_user_id}")
        await status.edit_text("✅ <b>Message sent to user.</b>", parse_mode=ParseMode.HTML)
        await message.answer(admin_panel_html(), reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    except Exception as e:
        err = str(e).lower()
        if any(k in err for k in ("chat not found", "user not found", "bot was blocked", "forbidden")):
            await status.edit_text(
                "❌ <b>Cannot deliver message.</b>\n"
                "<blockquote>Telegram bots cannot initiate chats with users who have never started the bot, "
                "or who have blocked the bot.\n\nThe user must open this bot and press /start first.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
        else:
            await status.edit_text(
                f"❌ Failed to send: <code>{html.escape(str(e))}</code>",
                parse_mode=ParseMode.HTML,
            )
    await state.clear()


@dp.message(AdminStates.sending_to_chat, F.from_user.id == ADMIN_ID)
async def handle_admin_chat_send_state(message: Message, state: FSMContext):
    data = await state.get_data()
    target_chat_id = data["target_chat_id"]
    status = await message.answer("⏳ <i>Posting anonymously...</i>", parse_mode=ParseMode.HTML)
    try:
        await safe_call_with_retry(lambda: bot.copy_message(chat_id=target_chat_id, from_chat_id=message.chat.id, message_id=message.message_id))
        await status.edit_text("✅ <b>Posted anonymously to group/channel.</b>", parse_mode=ParseMode.HTML)
        await message.answer(admin_panel_html(), reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    except Exception as e:
        await status.edit_text(f"❌ Failed to post: <code>{e}</code>", parse_mode=ParseMode.HTML)
    await state.clear()


@dp.message(F.chat.type == "private", F.from_user.id == ADMIN_ID, F.reply_to_message)
async def handle_admin_direct_reply(message: Message):
    target_user_id = db_get_relay_user(message.reply_to_message.message_id)
    if not target_user_id:
        await message.reply("⚠️ Could not find the original user for this message.")
        return
    try:
        await safe_call_with_retry(lambda: bot.copy_message(chat_id=target_user_id, from_chat_id=message.chat.id, message_id=message.message_id))
        text_log = message.text or message.caption or "[Media/Attachment]"
        db_log_message(target_user_id, "admin", text_log)
        await github_sync.push_db(f"chore: log direct reply to {target_user_id}")
        await message.reply("✅ Reply delivered.")
    except Exception as e:
        await message.reply(f"❌ Failed to send reply: {e}")


@dp.callback_query(F.data == "force:verify", F.from_user.id != ADMIN_ID)
async def cb_force_verify(callback: CallbackQuery):
    missing = await check_force_joins(bot, callback.from_user.id)
    if missing:
        await callback.answer("Please join all required groups/channels first.", show_alert=True)
        return
    await callback.message.edit_text(render_welcome_message(callback.from_user), parse_mode=ParseMode.HTML)
    await callback.answer("Verified!")


@dp.message(CommandStart(), F.from_user.id != ADMIN_ID)
async def user_start(message: Message):
    user = message.from_user
    db_upsert_user(user.id, user.username, user.full_name)
    missing = await check_force_joins(bot, user.id)
    if missing:
        await safe_call_with_retry(lambda: message.answer(
            "<b>🔐 Join Required</b>\n<blockquote>Please join the required group(s) or channel(s) below, then tap Verify.</blockquote>",
            reply_markup=build_force_join_keyboard(missing),
            parse_mode=ParseMode.HTML,
        ))
        return
    await safe_call_with_retry(lambda: message.answer(render_welcome_message(user), parse_mode=ParseMode.HTML))


@dp.message(F.chat.type == "private", F.from_user.id != ADMIN_ID)
async def user_to_admin(message: Message):
    user = message.from_user
    missing = await check_force_joins(bot, user.id)
    if missing:
        await safe_call_with_retry(lambda: message.answer(
            "<b>🔐 Join Required</b>\n<blockquote>Please join the required group(s) or channel(s) below before sending messages.</blockquote>",
            reply_markup=build_force_join_keyboard(missing),
            parse_mode=ParseMode.HTML,
        ))
        return
    db_upsert_user(user.id, user.username, user.full_name)
    text_log = message.text or message.caption or "[Media/Attachment]"
    db_log_message(user.id, "user", text_log)
    notify_enabled = db_get_setting("notify_enabled", "on") != "off"
    username_str = f"@{user.username}" if user.username else "No username"
    preview_text = html.escape(text_log[:220])

    if notify_enabled:
        alert_kb = InlineKeyboardBuilder()
        alert_kb.row(
            styled_button("📜 History", callback_data=f"user:view:{user.id}", style="primary"),
            styled_button("✉️ Reply", callback_data=f"user:reply:{user.id}", style="success"),
        )
        alert_msg = await safe_call_with_retry(lambda: bot.send_message(
            chat_id=ADMIN_ID,
            text="\n".join([
                "🔔 <b>Incoming User Notification</b>",
                f"<b>{html.escape(user.full_name)}</b> ({html.escape(username_str)}) messaged you.",
                f"🆔 <code>{user.id}</code>",
                f"<blockquote>{preview_text}</blockquote>",
            ]),
            reply_markup=alert_kb.as_markup(),
            parse_mode=ParseMode.HTML,
        ))
        db_save_relay(alert_msg.message_id, user.id)

    forwarded = await safe_call_with_retry(lambda: message.forward(chat_id=ADMIN_ID))
    db_save_relay(forwarded.message_id, user.id)
    builder = InlineKeyboardBuilder()
    builder.row(
        styled_button("📜 History", callback_data=f"user:view:{user.id}", style="primary"),
        styled_button("✉️ Reply", callback_data=f"user:reply:{user.id}", style="success"),
    )
    info_msg = await safe_call_with_retry(lambda: bot.send_message(
        chat_id=ADMIN_ID,
        text="\n".join([
            f"📩 <b>New message from:</b> {html.escape(user.full_name)} ({html.escape(username_str)})",
            f"🆔 <code>{user.id}</code>",
            "<blockquote>Swipe-reply above or click Reply.</blockquote>",
        ]),
        reply_markup=builder.as_markup(),
        parse_mode=ParseMode.HTML,
    ))
    db_save_relay(info_msg.message_id, user.id)
    auto_reply = db_get_setting("auto_reply", "").strip()
    if auto_reply:
        safe_name = html.escape(user.first_name or "there")
        rendered = auto_reply.replace("{name}", safe_name).replace("{full_name}", html.escape(user.full_name or safe_name))
        await safe_call_with_retry(lambda: message.answer(
            f"<b>🤖 Auto-Reply</b>\n<blockquote>{html.escape(rendered)}</blockquote>",
            parse_mode=ParseMode.HTML,
        ))
    await github_sync.push_db(f"chore: log incoming message from {user.id}")


async def periodic_sync_loop():
    if not github_sync.enabled:
        return
    while True:
        await asyncio.sleep(SYNC_INTERVAL_SEC)
        await github_sync.push_db("chore: periodic DB backup")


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