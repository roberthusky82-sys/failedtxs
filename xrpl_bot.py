import asyncio
import websockets
import json
import time
from collections import defaultdict, deque
import aiohttp
import traceback
import re
import pickle
import os
import websockets.exceptions

# Configuration
TELEGRAM_TOKEN = ""
CHAT_ID = "-1002820897824"
PUBLIC_NODE_URL = "wss://xrplcluster.com"
MIN_BUY_XRP = 70  # Minimum XRP for buy transactions
MIN_SELL_XRP = 150  # Minimum XRP for sell transactions
MIN_FAILED_XRP = 25  # Minimum XRP for failed transactions
DATA_FILE = "wallet_data.pkl"
NEW_WALLET_AGE = 432000  # 5 days in seconds
MIN_WALLET_BALANCE = 500  # Minimum XRP balance for new wallet alerts
TRUSTLINE_COOLDOWN = 300  # Cooldown for trustline alerts per wallet (seconds)

# Data stores
WALLET_LABELS = {}
TRACKED_WALLETS = set()
MUTED_WALLETS = set()
EXCLUDED_ISSUERS = set()
PENDING_ACTIONS = {}  # (chat_id, message_id) -> (action, data, timestamp)
TRUSTLINE_ALERTS = {}  # wallet -> last_alert_time for trustline anti-spam

# Caches for optimization
address_validation_cache = {}  # address -> is_valid
html_escape_cache = {}  # text -> escaped_text
token_data_cache = {}  # issuer -> (data, ts)
TOKEN_DATA_TTL = 60
balance_cache = {}  # account -> (balance, ts)
BALANCE_TTL = 10
account_creation_cache = {}  # account -> (creation_time, ts)
ACCOUNT_CREATION_TTL = 3600  # 1 hour cache for creation time

# Anti-duplicate and anti-spam
recent_sender_token = {}  # (sender, issuer) -> last_time
SAME_PAIR_COOLDOWN = 3  # seconds
sender_fail_counts = defaultdict(list)
SENDER_SPAM_WINDOW = 5
SENDER_SPAM_LIMIT = 3

# Transaction hash tracking
seen_hashes_deque = deque()
seen_hashes_set = set()
MAX_HASHES = 5000

# Wallet tracking cooldown
wallet_tracking_cooldown = {}  # wallet -> last_alert_time
WALLET_TRACKING_COOLDOWN = 30  # seconds


def load_data():
    global WALLET_LABELS, TRACKED_WALLETS, MUTED_WALLETS, EXCLUDED_ISSUERS, MIN_BUY_XRP, MIN_SELL_XRP, MIN_FAILED_XRP
    try:
        if os.path.exists(DATA_FILE):
            with open(DATA_FILE, 'rb') as f:
                data = pickle.load(f)
                WALLET_LABELS.update(data.get('wallet_labels', {}))
                TRACKED_WALLETS.update(data.get('tracked_wallets', set()))
                MUTED_WALLETS.update(data.get('muted_wallets', set()))
                EXCLUDED_ISSUERS.update(data.get('excluded_issuers', set()))
                MIN_BUY_XRP = data.get('min_buy_xrp', MIN_BUY_XRP)
                MIN_SELL_XRP = data.get('min_sell_xrp', MIN_SELL_XRP)
                MIN_FAILED_XRP = data.get('min_failed_xrp', MIN_FAILED_XRP)
            print("Data loaded")
    except Exception as e:
        print(f"Error loading data: {e}")


def save_data():
    try:
        data = {
            'wallet_labels': WALLET_LABELS,
            'tracked_wallets': TRACKED_WALLETS,
            'muted_wallets': MUTED_WALLETS,
            'excluded_issuers': EXCLUDED_ISSUERS,
            'min_buy_xrp': MIN_BUY_XRP,
            'min_sell_xrp': MIN_SELL_XRP,
            'min_failed_xrp': MIN_FAILED_XRP
        }
        with open(DATA_FILE, 'wb') as f:
            pickle.dump(data, f)
        print("Data saved")
    except Exception as e:
        print(f"Error saving data: {e}")


# Initialize data
load_data()


def esc_html(text):
    text = str(text)
    if text in html_escape_cache:
        return html_escape_cache[text]
    escaped = (text.replace("&", "&amp;")
               .replace("<", "&lt;")
               .replace(">", "&gt;")
               .replace('"', "&quot;"))
    html_escape_cache[text] = escaped
    if len(html_escape_cache) > 1000:  # Limit cache size
        html_escape_cache.pop(next(iter(html_escape_cache)))
    return escaped


def format_currency(value):
    if value is None: return "N/A"
    try:
        value = float(value)
    except Exception:
        return "N/A"
    if value >= 1_000_000: return f"${value / 1_000_000:.1f}M"
    if value >= 1_000: return f"${value / 1_000:.1f}K"
    return f"${value:,.2f}"


def get_wallet_label(address):
    if address in WALLET_LABELS:
        return WALLET_LABELS[address]
    return address


def is_valid_xrpl_address(address):
    if address in address_validation_cache:
        return address_validation_cache[address]
    pattern = r'^r[1-9A-HJ-NP-Za-km-z]{24,34}$'
    is_valid = re.match(pattern, address) is not None
    address_validation_cache[address] = is_valid
    if len(address_validation_cache) > 1000:  # Limit cache size
        address_validation_cache.pop(next(iter(address_validation_cache)))
    return is_valid


def is_valid_issuer(issuer):
    return is_valid_xrpl_address(issuer)


async def send_telegram_message(chat_id, text, parse_mode="HTML", reply_markup=None, reply_to_message_id=None):
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        data = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": parse_mode,
            "disable_web_page_preview": True
        }
        if reply_markup:
            data["reply_markup"] = json.dumps(reply_markup)
        if reply_to_message_id:
            data["reply_to_message_id"] = reply_to_message_id
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=data) as resp:
                if resp.status != 200:
                    print(f"Telegram error: {await resp.text()}")
                return await resp.json()
    except Exception as e:
        print(f"Error sending Telegram message: {e}")
        return None


async def split_and_send_message(chat_id, text, parse_mode="HTML", reply_markup=None, reply_to_message_id=None):
    """Splits long messages to comply with Telegram's 4096 character limit."""
    MAX_MESSAGE_LENGTH = 4096
    if len(text) <= MAX_MESSAGE_LENGTH:
        return await send_telegram_message(chat_id, text, parse_mode, reply_markup, reply_to_message_id)

    messages = []
    current_message = ""
    lines = text.split('\n')
    for line in lines:
        if len(current_message) + len(line) + 1 > MAX_MESSAGE_LENGTH:
            messages.append(current_message)
            current_message = line + '\n'
        else:
            current_message += line + '\n'
    if current_message:
        messages.append(current_message)

    results = []
    for i, msg in enumerate(messages):
        current_reply_markup = reply_markup if i == 0 else None
        current_reply_to = reply_to_message_id if i == 0 else None
        result = await send_telegram_message(chat_id, msg, parse_mode, current_reply_markup, current_reply_to)
        results.append(result)
    return results


async def set_bot_commands():
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/setMyCommands"
        commands = [
            {"command": "add", "description": "Add wallet (/add <address>)"},
            {"command": "addwallet", "description": "Add wallet (alias /add)"},
            {"command": "mute", "description": "Mute wallet (/mute <address>)"},
            {"command": "unmute", "description": "Unmute wallet (/unmute <address>)"},
            {"command": "track", "description": "Track wallet (/track <address>)"},
            {"command": "untrack", "description": "Untrack wallet (/untrack <address>)"},
            {"command": "muteissuer", "description": "Mute issuer (/muteissuer <issuer>)"},
            {"command": "unmuteissuer", "description": "Unmute issuer (/unmuteissuer <issuer>)"},
            {"command": "setminbuy", "description": "Set minimum XRP for buy transactions (/setminbuy <amount>)"},
            {"command": "setminsell", "description": "Set minimum XRP for sell transactions (/setminsell <amount>)"},
            {"command": "setminfailed", "description": "Set minimum XRP for failed transactions (/setminfailed <amount>)"},
            {"command": "showsettings", "description": "Show current minimum transaction settings"},
            {"command": "list", "description": "List tracked, muted wallets, and issuers"},
            {"command": "wallets", "description": "Manage wallets (buttons)"},
            {"command": "help", "description": "Show help"}
        ]
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json={"commands": commands}) as resp:
                if resp.status != 200:
                    print("Failed to set bot commands:", await resp.text())
                else:
                    print("Bot commands set.")
    except Exception as e:
        print(f"Error setting bot commands: {e}")
        traceback.print_exc()


async def send_wallet_management_keyboard(chat_id, reply_to_message_id=None):
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "➕ Add Wallet", "callback_data": "add_wallet"},
                {"text": "🔇 Mute Wallet", "callback_data": "mute_wallet"}
            ],
            [
                {"text": "👀 Track Wallet", "callback_data": "track_wallet"},
                {"text": "❌ Remove Wallet", "callback_data": "remove_wallet"}
            ],
            [
                {"text": "🔇 Mute Issuer", "callback_data": "mute_issuer"},
                {"text": "🔊 Unmute Issuer", "callback_data": "unmute_issuer"}
            ],
            [
                {"text": "📋 List All", "callback_data": "list_all"},
                {"text": "🔄 Reset Settings", "callback_data": "reset_all"}
            ],
            [
                {"text": "⚙️ Show Settings", "callback_data": "show_settings"}
            ]
        ]
    }
    message = "💰 <b>Wallet and Issuer Management</b>\n\nSelect an action:"
    await send_telegram_message(chat_id, message, reply_markup=keyboard, reply_to_message_id=reply_to_message_id)


async def handle_callback_query(callback_query):
    try:
        chat_id = callback_query['message']['chat']['id']
        message_id = callback_query['message']['message_id']
        data = callback_query['data']
        user_id = callback_query['from']['id']

        await answer_callback_query(callback_query['id'])

        if str(chat_id) != CHAT_ID:
            return

        if data == "add_wallet":
            response = await send_telegram_message(chat_id, "💡 Enter wallet address to add:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("add_wallet", None, time.time())

        elif data == "mute_wallet":
            response = await send_telegram_message(chat_id, "💡 Enter wallet address to mute:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("mute_wallet", None, time.time())

        elif data == "track_wallet":
            response = await send_telegram_message(chat_id, "💡 Enter wallet address to track:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("track_wallet", None, time.time())

        elif data == "remove_wallet":
            response = await send_telegram_message(chat_id, "💡 Enter wallet address to remove:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("remove_wallet", None, time.time())

        elif data == "mute_issuer":
            response = await send_telegram_message(chat_id, "💡 Enter issuer address to mute:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("mute_issuer", None, time.time())

        elif data == "unmute_issuer":
            response = await send_telegram_message(chat_id, "💡 Enter issuer address to unmute:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("unmute_issuer", None, time.time())

        elif data == "list_all":
            await list_all_command(chat_id, message_id)

        elif data == "show_settings":
            await show_settings_command(chat_id, message_id)

        elif data == "reset_all":
            keyboard = {
                "inline_keyboard": [
                    [
                        {"text": "✅ Yes, Reset", "callback_data": "confirm_reset"},
                        {"text": "❌ No, Cancel", "callback_data": "cancel_reset"}
                    ]
                ]
            }
            await send_telegram_message(chat_id,
                                        "⚠️ <b>Warning!</b>\nAre you sure you want to reset ALL settings? This cannot be undone.",
                                        reply_markup=keyboard, reply_to_message_id=message_id)

        elif data == "confirm_reset":
            global WALLET_LABELS, TRACKED_WALLETS, MUTED_WALLETS, EXCLUDED_ISSUERS
            WALLET_LABELS = {}
            TRACKED_WALLETS = set()
            MUTED_WALLETS = set()
            EXCLUDED_ISSUERS = set()
            save_data()
            await send_telegram_message(chat_id, "✅ Settings reset to empty",
                                        reply_to_message_id=message_id)

        elif data == "cancel_reset":
            await send_telegram_message(chat_id, "❌ Reset cancelled", reply_to_message_id=message_id)

    except Exception as e:
        print(f"Error handling callback: {e}")
        traceback.print_exc()


async def answer_callback_query(callback_query_id):
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/answerCallbackQuery"
        data = {"callback_query_id": callback_query_id}
        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=data) as resp:
                if resp.status != 200:
                    print(f"Callback answer error: {await resp.text()}")
    except Exception as e:
        print(f"Error answering callback: {e}")


async def show_settings_command(chat_id, reply_to_message_id=None):
    message_text = (
        "⚙️ <b>Current Transaction Settings</b> ⚙️\n\n"
        f"💸 Minimum Buy XRP: {MIN_BUY_XRP} XRP\n"
        f"📉 Minimum Sell XRP: {MIN_SELL_XRP} XRP\n"
        f"❌ Minimum Failed XRP: {MIN_FAILED_XRP} XRP\n\n"
        "💡 Use /setminbuy, /setminsell, /setminfailed to change these values."
    )
    await send_telegram_message(chat_id, message_text, reply_to_message_id=reply_to_message_id)


async def list_all_command(chat_id, reply_to_message_id=None):
    message_text = "🌟 <b>Bot Settings</b> 🌟\n\n"

    message_text += "⚙️ <b>Transaction Thresholds</b>:\n"
    message_text += f"💸 Min Buy XRP: {MIN_BUY_XRP}\n"
    message_text += f"📉 Min Sell XRP: {MIN_SELL_XRP}\n"
    message_text += f"❌ Min Failed XRP: {MIN_FAILED_XRP}\n\n"

    message_text += f"🏷️ Labeled ({len(WALLET_LABELS)}): "
    if WALLET_LABELS:
        message_text += ", ".join(
            f"<code>{w}</code>({l})" for w, l in sorted(WALLET_LABELS.items(), key=lambda x: x[1]))
    else:
        message_text += "None"
    message_text += "\n"

    message_text += f"👀 Tracked ({len(TRACKED_WALLETS)}): "
    if TRACKED_WALLETS:
        message_text += ", ".join(
            f"<code>{w}</code>({WALLET_LABELS.get(w, 'No label')})" for w in sorted(TRACKED_WALLETS))
    else:
        message_text += "None"
    message_text += "\n"

    message_text += f"🔇 Muted Wallets ({len(MUTED_WALLETS)}): "
    if MUTED_WALLETS:
        message_text += ", ".join(
            f"<code>{w}</code>({WALLET_LABELS.get(w, 'No label')})" for w in sorted(MUTED_WALLETS))
    else:
        message_text += "None"
    message_text += "\n"

    message_text += f"🚫 Muted Issuers ({len(EXCLUDED_ISSUERS)}): "
    if EXCLUDED_ISSUERS:
        message_text += ", ".join(f"<code>{i}</code>" for i in sorted(EXCLUDED_ISSUERS))
    else:
        message_text += "None"
    message_text += "\n💎 <i>Click addresses to copy. Use /wallets to manage.</i> 💎"

    await split_and_send_message(chat_id, message_text, reply_to_message_id=reply_to_message_id)


async def process_channel_command(message):
    global MIN_BUY_XRP, MIN_SELL_XRP, MIN_FAILED_XRP
    try:
        if 'text' not in message:
            return

        text = message['text']
        message_id = message['message_id']
        chat_id = message['chat']['id']

        if str(chat_id) != CHAT_ID:
            return

        if text.startswith('/wallets'):
            await send_wallet_management_keyboard(chat_id, message_id)
            return

        if text.startswith('/add') or text.startswith('/addwallet'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /add <wallet_address>",
                                            reply_to_message_id=message_id)
                return

            wallet_address = parts[1].strip()
            if not is_valid_xrpl_address(wallet_address):
                await send_telegram_message(chat_id, "❌ Invalid XRPL address format", reply_to_message_id=message_id)
                return

            response = await send_telegram_message(chat_id, "💡 Name this wallet:",
                                                   reply_to_message_id=message_id)
            if response and 'result' in response:
                request_message_id = response['result']['message_id']
                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("add_name", wallet_address, time.time())
            return

        elif text.startswith('/mute'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /mute <wallet_address>",
                                            reply_to_message_id=message_id)
                return

            wallet_address = parts[1].strip()
            if not is_valid_xrpl_address(wallet_address):
                await send_telegram_message(chat_id, "❌ Invalid XRPL address format", reply_to_message_id=message_id)
                return

            MUTED_WALLETS.add(wallet_address)
            if wallet_address in TRACKED_WALLETS:
                TRACKED_WALLETS.remove(wallet_address)
            save_data()
            await send_telegram_message(chat_id, f"✅ Wallet {wallet_address} muted",
                                        reply_to_message_id=message_id)
            return

        elif text.startswith('/unmute'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /unmute <wallet_address>",
                                            reply_to_message_id=message_id)
                return

            wallet_address = parts[1].strip()
            if not is_valid_xrpl_address(wallet_address):
                await send_telegram_message(chat_id, "❌ Invalid XRPL address format", reply_to_message_id=message_id)
                return

            if wallet_address in MUTED_WALLETS:
                MUTED_WALLETS.remove(wallet_address)
                save_data()
                await send_telegram_message(chat_id, f"✅ Wallet {wallet_address} unmuted",
                                            reply_to_message_id=message_id)
            else:
                await send_telegram_message(chat_id, f"❌ Wallet {wallet_address} not muted",
                                            reply_to_message_id=message_id)
            return

        elif text.startswith('/track'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /track <wallet_address>",
                                            reply_to_message_id=message_id)
                return

            wallet_address = parts[1].strip()
            if not is_valid_xrpl_address(wallet_address):
                await send_telegram_message(chat_id, "❌ Invalid XRPL address format", reply_to_message_id=message_id)
                return

            TRACKED_WALLETS.add(wallet_address)
            if wallet_address in MUTED_WALLETS:
                MUTED_WALLETS.remove(wallet_address)
            save_data()
            await send_telegram_message(chat_id, f"✅ Wallet {wallet_address} added for tracking",
                                        reply_to_message_id=message_id)
            return

        elif text.startswith('/untrack'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /untrack <wallet_address>",
                                            reply_to_message_id=message_id)
                return

            wallet_address = parts[1].strip()
            if not is_valid_xrpl_address(wallet_address):
                await send_telegram_message(chat_id, "❌ Invalid XRPL address format", reply_to_message_id=message_id)
                return

            if wallet_address in TRACKED_WALLETS:
                TRACKED_WALLETS.remove(wallet_address)
                save_data()
                await send_telegram_message(chat_id, f"✅ Wallet {wallet_address} removed from tracking",
                                            reply_to_message_id=message_id)
            else:
                await send_telegram_message(chat_id, f"❌ Wallet {wallet_address} not tracked",
                                            reply_to_message_id=message_id)
            return

        elif text.startswith('/muteissuer'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /muteissuer <issuer>",
                                            reply_to_message_id=message_id)
                return

            issuer = parts[1].strip()
            if not is_valid_issuer(issuer):
                await send_telegram_message(chat_id, "❌ Invalid issuer format", reply_to_message_id=message_id)
                return

            EXCLUDED_ISSUERS.add(issuer)
            save_data()
            await send_telegram_message(chat_id, f"✅ Issuer {issuer} muted",
                                        reply_to_message_id=message_id)
            return

        elif text.startswith('/unmuteissuer'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /unmuteissuer <issuer>",
                                            reply_to_message_id=message_id)
                return

            issuer = parts[1].strip()
            if not is_valid_issuer(issuer):
                await send_telegram_message(chat_id, "❌ Invalid issuer format", reply_to_message_id=message_id)
                return

            if issuer in EXCLUDED_ISSUERS:
                EXCLUDED_ISSUERS.remove(issuer)
                save_data()
                await send_telegram_message(chat_id, f"✅ Issuer {issuer} unmuted",
                                            reply_to_message_id=message_id)
            else:
                await send_telegram_message(chat_id, f"❌ Issuer {issuer} not muted",
                                            reply_to_message_id=message_id)
            return

        elif text.startswith('/setminbuy'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /setminbuy <amount>",
                                            reply_to_message_id=message_id)
                return

            try:
                amount = float(parts[1].strip())
                if amount <= 0:
                    raise ValueError("Amount must be positive")
                MIN_BUY_XRP = amount
                save_data()
                await send_telegram_message(chat_id, f"✅ Minimum Buy XRP set to {amount} XRP",
                                            reply_to_message_id=message_id)
            except ValueError:
                await send_telegram_message(chat_id, "❌ Invalid amount. Please provide a positive number.",
                                            reply_to_message_id=message_id)
            return

        elif text.startswith('/setminsell'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /setminsell <amount>",
                                            reply_to_message_id=message_id)
                return

            try:
                amount = float(parts[1].strip())
                if amount <= 0:
                    raise ValueError("Amount must be positive")
                MIN_SELL_XRP = amount
                save_data()
                await send_telegram_message(chat_id, f"✅ Minimum Sell XRP set to {amount} XRP",
                                            reply_to_message_id=message_id)
            except ValueError:
                await send_telegram_message(chat_id, "❌ Invalid amount. Please provide a positive number.",
                                            reply_to_message_id=message_id)
            return

        elif text.startswith('/setminfailed'):
            parts = text.split()
            if len(parts) < 2:
                await send_telegram_message(chat_id, "❌ Use: /setminfailed <amount>",
                                            reply_to_message_id=message_id)
                return

            try:
                amount = float(parts[1].strip())
                if amount <= 0:
                    raise ValueError("Amount must be positive")
                MIN_FAILED_XRP = amount
                save_data()
                await send_telegram_message(chat_id, f"✅ Minimum Failed XRP set to {amount} XRP",
                                            reply_to_message_id=message_id)
            except ValueError:
                await send_telegram_message(chat_id, "❌ Invalid amount. Please provide a positive number.",
                                            reply_to_message_id=message_id)
            return

        elif text.startswith('/showsettings'):
            await show_settings_command(chat_id, message_id)
            return

        elif text.startswith('/list'):
            await list_all_command(chat_id, message_id)
            return

        elif text.startswith('/help'):
            help_text = """
🤖 <b>Bot Commands:</b>

/wallets - Manage wallets and issuers via buttons
/add <address> - Add wallet for tracking
/addwallet <address> - Alias for /add
/mute <address> - Mute wallet
/unmute <address> - Unmute wallet
/track <address> - Track wallet
/untrack <address> - Untrack wallet
/muteissuer <issuer> - Mute issuer
/unmuteissuer <issuer> - Unmute issuer
/setminbuy <amount> - Set minimum XRP for buy transactions
/setminsell <amount> - Set minimum XRP for sell transactions
/setminfailed <amount> - Set minimum XRP for failed transactions
/showsettings - Show current minimum transaction settings
/list - List all wallets, issuers, and settings
/help - Show this help

💡 After /add, the bot will ask for a wallet name.
💡 Use buttons via /wallets for easier management.
            """
            await send_telegram_message(chat_id, help_text, reply_to_message_id=message_id)
            return

        else:
            if 'reply_to_message' in message:
                reply_to = message['reply_to_message']
                key = (str(chat_id), reply_to['message_id'])

                if key in PENDING_ACTIONS:
                    action, data, timestamp = PENDING_ACTIONS[key]

                    if time.time() - timestamp > 300:
                        del PENDING_ACTIONS[key]
                        await send_telegram_message(chat_id, "❌ Response timeout", reply_to_message_id=message_id)
                        return

                    if action == "add_name":
                        wallet_name = text.strip()
                        wallet_address = data
                        WALLET_LABELS[wallet_address] = wallet_name
                        if wallet_address in MUTED_WALLETS:
                            MUTED_WALLETS.remove(wallet_address)
                        save_data()
                        await send_telegram_message(chat_id, f"✅ Wallet {wallet_address} added as '{wallet_name}'",
                                                    reply_to_message_id=message_id)
                        del PENDING_ACTIONS[key]

                    elif action in ["add_wallet", "mute_wallet", "track_wallet", "remove_wallet", "mute_issuer",
                                    "unmute_issuer"]:
                        entry = text.strip()
                        if action in ["add_wallet", "mute_wallet", "track_wallet", "remove_wallet"]:
                            if not is_valid_xrpl_address(entry):
                                await send_telegram_message(chat_id, "❌ Invalid XRPL address format",
                                                            reply_to_message_id=message_id)
                                return
                        else:
                            if not is_valid_issuer(entry):
                                await send_telegram_message(chat_id, "❌ Invalid issuer format",
                                                            reply_to_message_id=message_id)
                                return

                        if action == "add_wallet":
                            response = await send_telegram_message(chat_id, "💡 Name this wallet:",
                                                                   reply_to_message_id=message_id)
                            if response and 'result' in response:
                                request_message_id = response['result']['message_id']
                                PENDING_ACTIONS[(str(chat_id), request_message_id)] = ("add_name", entry, time.time())

                        elif action == "mute_wallet":
                            MUTED_WALLETS.add(entry)
                            if entry in TRACKED_WALLETS:
                                TRACKED_WALLETS.remove(entry)
                            save_data()
                            await send_telegram_message(chat_id, f"✅ Wallet {entry} muted",
                                                        reply_to_message_id=message_id)

                        elif action == "track_wallet":
                            TRACKED_WALLETS.add(entry)
                            if entry in MUTED_WALLETS:
                                MUTED_WALLETS.remove(entry)
                            save_data()
                            await send_telegram_message(chat_id, f"✅ Wallet {entry} added for tracking",
                                                        reply_to_message_id=message_id)

                        elif action == "remove_wallet":
                            if entry in TRACKED_WALLETS:
                                TRACKED_WALLETS.remove(entry)
                            if entry in MUTED_WALLETS:
                                MUTED_WALLETS.remove(entry)
                            if entry in WALLET_LABELS:
                                del WALLET_LABELS[entry]
                            save_data()
                            await send_telegram_message(chat_id, f"✅ Wallet {entry} removed",
                                                        reply_to_message_id=message_id)

                        elif action == "mute_issuer":
                            EXCLUDED_ISSUERS.add(entry)
                            save_data()
                            await send_telegram_message(chat_id, f"✅ Issuer {entry} muted",
                                                        reply_to_message_id=message_id)

                        elif action == "unmute_issuer":
                            if entry in EXCLUDED_ISSUERS:
                                EXCLUDED_ISSUERS.remove(entry)
                                save_data()
                                await send_telegram_message(chat_id, f"✅ Issuer {entry} unmuted",
                                                            reply_to_message_id=message_id)
                            else:
                                await send_telegram_message(chat_id, f"❌ Issuer {entry} not muted",
                                                            reply_to_message_id=message_id)

                        del PENDING_ACTIONS[key]

    except Exception as e:
        print(f"Error processing channel command: {e}")
        traceback.print_exc()


async def get_xrp_token_data(issuer):
    now = time.time()
    entry = token_data_cache.get(issuer)
    if entry and now - entry[1] < TOKEN_DATA_TTL:
        return entry[0]
    try:
        url = f"https://api.dexscreener.com/latest/dex/search/?q={issuer}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=10) as resp:
                response = await resp.json()
        if 'pairs' in response and response['pairs']:
            pair = response['pairs'][0]
            data = {
                'ticker': pair['baseToken'].get('symbol', issuer[:4] + ".." + issuer[-2:]),
                'mcap': pair.get('fdv') or (
                    pair.get('liquidity', {}).get('usd') * 10 if pair.get('liquidity') else None),
                'liquidity': pair.get('liquidity', {}).get('usd') if pair.get('liquidity') else None,
                'price_change': pair.get('priceChange', {}).get('h24') if pair.get('priceChange') else None,
                'supply': pair.get('baseToken', {}).get('totalSupply', None)
            }
            token_data_cache[issuer] = (data, now)
            return data
    except Exception as e:
        print(f"DexScreener error for issuer {issuer}: {e}")
    fallback = {
        'ticker': issuer[:4] + ".." + issuer[-2:],
        'mcap': None,
        'liquidity': None,
        'price_change': None,
        'supply': None
    }
    token_data_cache[issuer] = (fallback, now)
    return fallback


async def get_xrp_balance_via_client(account, xrpl_client):
    now = time.time()
    entry = balance_cache.get(account)
    if entry and now - entry[1] < BALANCE_TTL:
        return entry[0]
    try:
        resp = await xrpl_client.send_command({
            "command": "account_info",
            "account": account,
            "ledger_index": "validated",
            "strict": True
        }, timeout=8)
        if "result" in resp and "account_data" in resp["result"]:
            balance = int(resp["result"]["account_data"]["Balance"]) / 1_000_000
            balance_cache[account] = (balance, now)
            return balance
    except Exception as e:
        print(f"Balance check error for {account}: {e}")
    return None


async def get_account_creation_time(account, xrpl_client):
    now = time.time()
    entry = account_creation_cache.get(account)
    if entry and now - entry[1] < ACCOUNT_CREATION_TTL:
        return entry[0]

    try:
        resp = await xrpl_client.send_command({
            "command": "account_tx",
            "account": account,
            "limit": 1,
            "forward": True,
            "ledger_index_min": -1,
            "ledger_index_max": -1
        }, timeout=10)

        if "result" in resp and "transactions" in resp["result"] and len(resp["result"]["transactions"]) > 0:
            first_tx = resp["result"]["transactions"][0]
            tx_date = first_tx.get("date", 0)
            creation_time = tx_date + 946684800  # Convert to Unix timestamp
            account_creation_cache[account] = (creation_time, now)
            return creation_time
    except Exception as e:
        print(f"Error checking account creation time for {account}: {e}")

    return None


async def send_trustline_alert(wallet, issuer, tx_hash, balance, xrpl_client):
    now = time.time()
    if wallet in TRUSTLINE_ALERTS and now - TRUSTLINE_ALERTS[wallet] < TRUSTLINE_COOLDOWN:
        return
    TRUSTLINE_ALERTS[wallet] = now

    token_data = await get_xrp_token_data(issuer)
    ticker = token_data['ticker']
    ticker_hex = ticker.encode('utf-8').hex().upper().ljust(40, '0')

    balance_text = f"{balance:,.2f} XRP"
    dex_url = f"https://dexscreener.com/xrpl/{ticker_hex}.{issuer}_xrp"
    mcap_str = f'<a href="{dex_url}">📊 MCap: {format_currency(token_data["mcap"])}</a>'
    liquidity_str = format_currency(token_data['liquidity'])
    wallet_label = get_wallet_label(wallet)

    magnetic_url = f"https://xmagnetic.org/ru/wallet/{wallet}?network=mainnet"
    wallet_link = f'<a href="{magnetic_url}">Wallet</a>'
    tx_url = f"https://xrpscan.com/tx/{tx_hash}"
    xtr_scanner_url = f"https://t.me/XTRScanner_bot?start={issuer}"
    bubble_map_url = f"https://xrplmemebubbles.com/tokeninfo?issuer={issuer}&currency={ticker_hex}"
    tx_link = f'<a href="{tx_url}">⛏ Tx</a> | <a href="{xtr_scanner_url}">🔍 XTR Scanner</a> | <a href="{bubble_map_url}">Bubble Map</a>'

    msg = (
        f"🆕 <b>New Wallet Added Trustline to ${ticker}!</b>\n\n"
        f"<b>🌈 Token (CA):</b> <code>{esc_html(issuer)}</code>\n"
        f"{mcap_str}\n"
        f"💧 Liquidity: {liquidity_str}\n\n"
        f"👤 {wallet_link}: <code>{esc_html(wallet)}</code>\n"
        f"┖ Balance: {balance_text}\n"
        f"┖ Action: Added Trustline\n\n"
        f"{tx_link}"
    )

    keyboard = {
        "inline_keyboard": [
            [{"text": "🚀 Buy Now", "url": f"https://t.me/XrpLedgerSniperBot?start={issuer}"}]
        ]
    }

    await send_telegram_message(CHAT_ID, msg, reply_markup=keyboard)


async def send_wallet_tracking_alert(sender, issuer, tx_hash, trade_amount, is_sell, xrpl_client):
    now = time.time()
    if sender in wallet_tracking_cooldown and now - wallet_tracking_cooldown[sender] < WALLET_TRACKING_COOLDOWN:
        return
    wallet_tracking_cooldown[sender] = now

    balance = await get_xrp_balance_via_client(sender, xrpl_client)
    token_data = await get_xrp_token_data(issuer)
    ticker = token_data['ticker']
    ticker_hex = ticker.encode('utf-8').hex().upper().ljust(40, '0')

    balance_text = f"{balance:,.2f} XRP" if balance is not None else "N/A"
    dex_url = f"https://dexscreener.com/xrpl/{ticker_hex}.{issuer}_xrp"
    mcap_str = f'<a href="{dex_url}">📊 MCap: {format_currency(token_data["mcap"])}</a>'
    liquidity_str = format_currency(token_data['liquidity'])
    sender_label = get_wallet_label(sender)

    trade_amount_formatted = f"{int(trade_amount)}" if trade_amount == int(trade_amount) else f"{trade_amount:,.2f}"

    magnetic_url = f"https://xmagnetic.org/ru/wallet/{sender}?network=mainnet"
    wallet_link = f'<a href="{magnetic_url}">Buyer</a>'
    tx_url = f"https://xrpscan.com/tx/{tx_hash}"
    xtr_scanner_url = f"https://t.me/XTRScanner_bot?start={issuer}"
    bubble_map_url = f"https://xrplmemebubbles.com/tokeninfo?issuer={issuer}&currency={ticker_hex}"
    tx_link = f'<a href="{tx_url}">⛏ Tx</a> | <a href="{xtr_scanner_url}">🔍 XTR Scanner</a> | <a href="{bubble_map_url}">Bubble Map</a>'

    if is_sell:
        title = f"🔴 Sell: {sender_label} sold ${token_data['ticker']}"
        action = "Sold"
    else:
        title = f"🟢 Buy: {sender_label} bought ${token_data['ticker']}"
        action = "Bought"

    msg = (
        f"👀 <b>{title}</b> \n\n"
        f"<b>🌈 (CA):</b> <code>{esc_html(issuer)}</code>\n\n"
        f"{mcap_str}\n"
        f"💧 Liquidity: {liquidity_str}\n\n"
        f"👤 {wallet_link}: <code>{esc_html(sender)}</code>\n"
        f"┖ Balance: {balance_text}\n"
        f"┖ {action}: {trade_amount_formatted} XRP\n\n"
        f"{tx_link}"
    )

    await send_alert(msg, issuer, tx_hash, False, is_sell, False, sender, True)


async def send_alert(msg, issuer, tx_hash, is_big_trade=False, is_sell=False, is_failed=False, sender="",
                     is_tracked_wallet=False):
    try:
        token_data = await get_xrp_token_data(issuer)
        ticker = token_data['ticker']
        ticker_hex = ticker.encode('utf-8').hex().upper().ljust(40, '0')
        dex_url = f"https://dexscreener.com/xrpl/{ticker_hex}.{issuer}_xrp"

        keyboard = [
            [{"text": "🚀🚀 FAST BUY 🚀🚀", "url": f"https://t.me/XrpLedgerSniperBot?start={issuer}"}]
        ]

        await send_telegram_message(CHAT_ID, msg, reply_markup={"inline_keyboard": keyboard})
    except Exception as e:
        print(f"Error sending alert: {e}")
        traceback.print_exc()


async def process_trustline(tx, meta, xrpl_client):
    try:
        wallet = tx.get("Account")
        if wallet in MUTED_WALLETS:
            return

        if meta.get("TransactionResult") != "tesSUCCESS":
            return

        limit_amount = tx.get("LimitAmount", {})
        issuer = limit_amount.get("issuer")
        if not issuer or issuer in EXCLUDED_ISSUERS:
            return

        creation_time = await get_account_creation_time(wallet, xrpl_client)
        if not creation_time:
            return
        now = time.time()
        if now - creation_time > NEW_WALLET_AGE:
            return

        balance = await get_xrp_balance_via_client(wallet, xrpl_client)
        if balance is None or balance < MIN_WALLET_BALANCE:
            return

        await send_trustline_alert(wallet, issuer, tx.get("hash"), balance, xrpl_client)

    except Exception as e:
        print(f"Error processing trustline: {e}")
        traceback.print_exc()


async def process_transaction(tx, meta, xrpl_client):
    try:
        tx_hash = tx.get("hash")
        if tx_hash in seen_hashes_set:
            return
        seen_hashes_deque.append(tx_hash)
        seen_hashes_set.add(tx_hash)
        if len(seen_hashes_deque) > MAX_HASHES:
            old = seen_hashes_deque.popleft()
            seen_hashes_set.discard(old)

        sender = tx.get("Account")
        if sender in MUTED_WALLETS:
            return

        if tx.get("TransactionType") == "TrustSet":
            await process_trustline(tx, meta, xrpl_client)
            return

        result = meta.get("TransactionResult", "")
        is_failed = result.startswith("tec")
        is_payment = tx.get("TransactionType") == "Payment"

        if not is_payment:
            return

        amount = tx.get("Amount")
        sendmax = tx.get("SendMax")

        is_sell = False
        issuer = None
        trade_amount = 0

        if (isinstance(sendmax, dict) and
                sendmax.get("currency") != "XRP" and
                (isinstance(amount, str) or
                 (isinstance(amount, dict) and amount.get("currency") == "XRP"))):
            is_sell = True
            issuer = sendmax.get("issuer")
            if "delivered_amount" in meta:
                delivered_amt = meta["delivered_amount"]
                if isinstance(delivered_amt, str):
                    try:
                        trade_amount = int(delivered_amt) / 1_000_000
                    except Exception:
                        trade_amount = 0
                elif isinstance(delivered_amt, dict) and delivered_amt.get("currency") == "XRP":
                    try:
                        trade_amount = float(delivered_amt.get("value", 0))
                    except Exception:
                        trade_amount = 0
        else:
            if not isinstance(amount, dict):
                return
            issuer = amount.get("issuer")
            if not issuer:
                return
            if isinstance(sendmax, str):
                try:
                    trade_amount = int(sendmax) / 1_000_000
                except Exception:
                    trade_amount = 0
            elif isinstance(sendmax, dict) and sendmax.get("currency") == "XRP":
                try:
                    trade_amount = float(sendmax.get("value", 0))
                except Exception:
                    trade_amount = 0
            else:
                trade_amount = 0

        if issuer in EXCLUDED_ISSUERS:
            return

        to_remove = [k for k, t in recent_sender_token.items() if time.time() - t > SAME_PAIR_COOLDOWN]
        for k in to_remove:
            del recent_sender_token[k]

        is_tracked_wallet = sender in TRACKED_WALLETS
        if is_tracked_wallet and not is_failed:
            await send_wallet_tracking_alert(sender, issuer, tx_hash, trade_amount, is_sell, xrpl_client)
            return

        is_big_trade = False
        if is_sell:
            is_big_trade = trade_amount >= MIN_SELL_XRP and not is_failed
        else:
            is_big_trade = trade_amount >= MIN_BUY_XRP and not is_failed

        if not is_failed and not is_big_trade:
            return
        if is_failed and trade_amount < MIN_FAILED_XRP:
            return

        pair_key = (sender, issuer)
        if pair_key in recent_sender_token and time.time() - recent_sender_token[pair_key] < SAME_PAIR_COOLDOWN:
            return
        recent_sender_token[pair_key] = time.time()

        sender_times = [t for t in sender_fail_counts[sender] if time.time() - t < SENDER_SPAM_WINDOW]
        if len(sender_times) >= SENDER_SPAM_LIMIT:
            return
        sender_times.append(time.time())
        sender_fail_counts[sender] = sender_times

        balance_task = asyncio.create_task(get_xrp_balance_via_client(sender, xrpl_client))
        token_data_task = asyncio.create_task(get_xrp_token_data(issuer))
        token_data = await token_data_task
        ticker = token_data['ticker']
        ticker_hex = ticker.encode('utf-8').hex().upper().ljust(40, '0')

        balance = await balance_task
        balance_text = f"{balance:,.2f} XRP" if balance is not None else "N/A"
        dex_url = f"https://dexscreener.com/xrpl/{ticker_hex}.{issuer}_xrp"
        mcap_str = f'<a href="{dex_url}">📊 MCap: {format_currency(token_data["mcap"])}</a>'
        liquidity_str = format_currency(token_data['liquidity'])
        sender_label = get_wallet_label(sender)

        trade_amount_formatted = f"{int(trade_amount)}" if trade_amount == int(trade_amount) else f"{trade_amount:,.2f}"

        if is_big_trade:
            if is_sell:
                title = f"🔴 <b>{trade_amount_formatted} XRP</b> BIG SELL <b>${token_data['ticker']}</b> 🩸"
            else:
                title = f"🟢 <b>{trade_amount_formatted} XRP</b> BIG BUY <b>${token_data['ticker']}</b> ☘️"
        else:
            title = f"❌ <b>{trade_amount_formatted} XRP</b> | FAILED | <b>${token_data['ticker']}</b> 🟥"

        magnetic_url = f"https://xmagnetic.org/ru/wallet/{sender}?network=mainnet"
        buyer_link = f'<a href="{magnetic_url}">Buyer</a>'
        tx_url = f"https://xrpscan.com/tx/{tx_hash}"
        xtr_scanner_url = f"https://t.me/XTRScanner_bot?start={issuer}"
        bubble_map_url = f"https://xrplmemebubbles.com/tokeninfo?issuer={issuer}&currency={ticker_hex}"
        tx_link = f'<a href="{tx_url}">⛏ Tx</a> | <a href="{xtr_scanner_url}">🔍 XTR Scanner</a> | <a href="{bubble_map_url}">Bubble Map</a>'

        msg = (
            f"{title}\n\n"
            f"<b>🌈 (CA):</b> <code>{esc_html(issuer)}</code>\n\n"
            f"{mcap_str}\n"
            f"💧 Liquidity: {liquidity_str}\n\n"
            f"🦣 {buyer_link}: <code>{esc_html(sender)}</code>\n"
            f"┖ Balance: {balance_text}\n"
            f"┖ {'Received' if is_sell else 'Spent'}: {trade_amount_formatted} XRP\n\n"
            f"{tx_link}"
        )

        await send_alert(msg, issuer, tx_hash, is_big_trade, is_sell, is_failed, sender)

    except Exception as e:
        print(f"Transaction processing error: {e}")
        traceback.print_exc()


class XRPLClient:
    def __init__(self, url):
        self.url = url
        self.ws = None
        self._id_counter = 1
        self._pending = {}  # id -> future
        self.transaction_queue = asyncio.Queue()
        self._reader_task = None
        self._connected_event = asyncio.Event()
        self._run = True
        self._connect_lock = asyncio.Lock()

    async def connect_once(self):
        try:
            ws = await websockets.connect(self.url, ping_interval=20, ping_timeout=60)
            return ws
        except Exception as e:
            raise RuntimeError(f"Failed to connect to {self.url}: {e}")

    async def connect(self):
        async with self._connect_lock:
            if self.ws and getattr(self.ws, "open", False):
                return
            delay = 1.0
            max_delay = 60.0
            while self._run:
                try:
                    ws = await self.connect_once()
                    self.ws = ws
                    self._connected_event.set()
                    if not self._reader_task or self._reader_task.done():
                        self._reader_task = asyncio.create_task(self._reader())
                    print("XRPLClient: connected")
                    return
                except Exception as e:
                    print(f"XRPLClient connect error: {e}; retrying in {delay}s")
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, max_delay)

    async def close(self):
        self._run = False
        self._connected_event.clear()
        if self.ws:
            try:
                await self.ws.close()
            except Exception:
                pass
            self.ws = None
        if self._reader_task:
            try:
                self._reader_task.cancel()
                await self._reader_task
            except asyncio.CancelledError:
                pass

    async def _drain_pending_with_error(self, exc):
        for req_id, fut in list(self._pending.items()):
            if fut and not fut.done():
                try:
                    fut.set_exception(exc)
                except Exception:
                    pass
            self._pending.pop(req_id, None)

    async def _reader(self):
        backoff_delay = 1.0
        max_delay = 60.0
        while self._run:
            if not self.ws:
                try:
                    await self.connect()
                    backoff_delay = 1.0
                except Exception as e:
                    print(f"XRPLClient reader connect() failed: {e}")
                    await asyncio.sleep(backoff_delay)
                    backoff_delay = min(backoff_delay * 2, max_delay)
                    continue

            try:
                msg = await self.ws.recv()
                backoff_delay = 1.0
            except websockets.exceptions.ConnectionClosedOK as e:
                print(f"XRPLClient: connection closed (OK): {e}. Will attempt reconnect.")
                self._connected_event.clear()
                try:
                    if getattr(self.ws, "close_code", None) is None:
                        await self.ws.close()
                except Exception:
                    pass
                await self._drain_pending_with_error(RuntimeError("Connection closed"))
                self.ws = None
                await asyncio.sleep(backoff_delay)
                backoff_delay = min(backoff_delay * 2, max_delay)
                continue
            except websockets.exceptions.ConnectionClosedError as e:
                print(f"XRPLClient: connection closed (err): {e}. Will attempt reconnect.")
                self._connected_event.clear()
                try:
                    await self.ws.close()
                except Exception:
                    pass
                await self._drain_pending_with_error(RuntimeError("Connection closed with error"))
                self.ws = None
                await asyncio.sleep(backoff_delay)
                backoff_delay = min(backoff_delay * 2, max_delay)
                continue
            except Exception as e:
                print(f"XRPLClient reader error (recv): {e}")
                traceback.print_exc()
                self._connected_event.clear()
                try:
                    if self.ws:
                        await self.ws.close()
                except Exception:
                    pass
                await self._drain_pending_with_error(RuntimeError("Reader recv error"))
                self.ws = None
                await asyncio.sleep(backoff_delay)
                backoff_delay = min(backoff_delay * 2, max_delay)
                continue

            try:
                data = json.loads(msg)
            except Exception:
                print("Failed to parse WebSocket message")
                continue

            if isinstance(data, dict) and 'id' in data:
                req_id = data.get('id')
                fut = self._pending.pop(req_id, None)
                if fut and not fut.done():
                    fut.set_result(data)
                continue

            if isinstance(data, dict) and data.get('type') == 'transaction':
                try:
                    await self.transaction_queue.put(data)
                except Exception:
                    print("Failed to queue transaction")
                    continue

    async def send_command(self, command: dict, timeout=10):
        await self._connected_event.wait()
        req_id = self._id_counter
        self._id_counter += 1
        command_with_id = dict(command)
        command_with_id['id'] = req_id
        fut = asyncio.get_event_loop().create_future()
        self._pending[req_id] = fut
        try:
            await self.ws.send(json.dumps(command_with_id))
        except Exception as e:
            print(f"send_command send error: {e}, reconnecting and retrying...")
            try:
                if self.ws:
                    await self.ws.close()
            except Exception:
                pass
            self.ws = None
            self._connected_event.clear()
            self._pending.pop(req_id, None)
            await self._drain_pending_with_error(RuntimeError("Send failed, reconnecting"))
            await self.connect()
            req_id = self._id_counter
            self._id_counter += 1
            command_with_id = dict(command)
            command_with_id['id'] = req_id
            fut = asyncio.get_event_loop().create_future()
            self._pending[req_id] = fut
            try:
                await self.ws.send(json.dumps(command_with_id))
            except Exception as e:
                self._pending.pop(req_id, None)
                raise RuntimeError(f"Failed to send command after reconnect: {e}")

        try:
            res = await asyncio.wait_for(fut, timeout=timeout)
            return res
        except asyncio.TimeoutError:
            self._pending.pop(req_id, None)
            raise


async def monitor_transactions():
    xrpl_client = XRPLClient(PUBLIC_NODE_URL)
    backoff_delay = 1.0
    max_delay = 60.0
    while True:
        try:
            await xrpl_client.connect()
            try:
                sub_resp = await xrpl_client.send_command({
                    "command": "subscribe",
                    "streams": ["transactions"]
                }, timeout=10)
                print("Subscribed to transactions stream.")
            except Exception as e:
                print(f"Subscribe error: {e}")
                await xrpl_client.close()
                await asyncio.sleep(backoff_delay)
                backoff_delay = min(backoff_delay * 2, max_delay)
                continue

            print(f"Connected to {PUBLIC_NODE_URL} and listening for transactions...")
            print(
                f"Monitoring for buys ({MIN_BUY_XRP}+ XRP), sells ({MIN_SELL_XRP}+ XRP), failed trades ({MIN_FAILED_XRP}+ XRP)")
            print(f"Tracking {len(TRACKED_WALLETS)} wallets for all transactions")
            print(f"Monitoring new wallets (<5 days, 500+ XRP) for trustline additions")
            backoff_delay = 1.0

            while True:
                try:
                    data = await xrpl_client.transaction_queue.get()
                    tx = data.get("transaction", {})
                    meta = data.get("meta", {})
                    asyncio.create_task(process_transaction(tx, meta, xrpl_client))
                except Exception as e:
                    print(f"Error in monitor loop: {e}")
                    traceback.print_exc()
                    await asyncio.sleep(0.5)
        except Exception as e:
            print(f"Monitor transactions error: {e}")
            traceback.print_exc()
            await xrpl_client.close()
            await asyncio.sleep(backoff_delay)
            backoff_delay = min(backoff_delay * 2, max_delay)


async def poll_telegram_updates():
    last_update_id = 0
    backoff_delay = 1.0
    max_delay = 60.0
    while True:
        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates"
            params = {'offset': last_update_id + 1, 'timeout': 30}
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40)) as session:
                async with session.get(url, params=params) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data.get('ok'):
                            for update in data.get('result', []):
                                last_update_id = update['update_id']
                                if 'callback_query' in update:
                                    await handle_callback_query(update['callback_query'])
                                elif 'channel_post' in update:
                                    await process_channel_command(update['channel_post'])
                                elif 'message' in update and str(update['message']['chat']['id']) == CHAT_ID:
                                    await process_channel_command(update['message'])
                        else:
                            print("Telegram API error:", data)
                    else:
                        print(f"Telegram API error: Status {resp.status}, Response: {await resp.text()}")
            backoff_delay = 1.0
        except aiohttp.ClientError as e:
            print(f"Telegram polling error: {e}")
            traceback.print_exc()
            await asyncio.sleep(backoff_delay)
            backoff_delay = min(backoff_delay * 2, max_delay)
        except Exception as e:
            print(f"Unexpected error in Telegram polling: {e}")
            traceback.print_exc()
            await asyncio.sleep(backoff_delay)
            backoff_delay = min(backoff_delay * 2, max_delay)


async def main():
    await set_bot_commands()
    backoff_delay = 1.0
    max_delay = 60.0
    while True:
        try:
            await asyncio.gather(
                monitor_transactions(),
                poll_telegram_updates()
            )
        except Exception as e:
            print(f"Fatal error in main loop: {e}")
            traceback.print_exc()
            await asyncio.sleep(backoff_delay)
            backoff_delay = min(backoff_delay * 2, max_delay)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Bot stopped by user")
    except Exception as e:
        print(f"Critical error: {e}")
        traceback.print_exc()
