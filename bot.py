import logging
import sqlite3
import os
import re
import random
import asyncio
import sys
import pytz
from datetime import time
from telegram import Update, Poll
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    ChatMemberHandler,
    MessageHandler,
    filters
)

import socket

original_getaddrinfo = socket.getaddrinfo

def ipv4_only_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    responses = original_getaddrinfo(host, port, family, type, proto, flags)

    ipv4_responses = [r for r in responses if r[0] == socket.AF_INET]
    return ipv4_responses if ipv4_responses else responses

socket.getaddrinfo = ipv4_only_getaddrinfo

# Configure logging to file
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=[
        logging.FileHandler("bot.log", encoding='utf-8'),
        logging.StreamHandler()
    ]
)

logging.getLogger("httpx").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)

# Configuration
DB_NAME = "/db/words_database.db"
CONFIG_FILE = "bot_config.env"
MOSCOW_TIMEZONE = pytz.timezone('Europe/Moscow')  # UTC+3

def load_config():
    """Load bot token from environment or config file"""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    
    if not token and os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, 'r') as f:
                for line in f:
                    if line.startswith("TELEGRAM_BOT_TOKEN="):
                        token = line.split('=')[1].strip()
                        break
        except Exception as e:
            logger.error(f"Config file error: {e}")
    
    if not token:
        logger.critical("Bot token not found!")
        sys.exit(1)
    
    return token

def init_database():
    """Initialize database file if missing"""
    if not os.path.exists(DB_NAME):
        with sqlite3.connect(DB_NAME) as conn:
            logger.info(f"Created new database: {DB_NAME}")

def safe_table_name(chat_id: int, suffix: str = "words") -> str:
    """Generate safe SQL table name from chat ID"""
    # Remove sign and keep only digits
    return f"chat_{re.sub(r'[^0-9]', '', str(chat_id))}_{suffix}"

def create_chat_table(chat_id: int):
    """Create word table for chat if not exists"""
    table_name = safe_table_name(chat_id, "words")
    
    try:
        with sqlite3.connect(DB_NAME) as conn:
            conn.execute(f"""
                CREATE TABLE IF NOT EXISTS "{table_name}" (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    word TEXT NOT NULL UNIQUE
                )
            """)
        logger.info(f"Created table for chat {chat_id}: {table_name}")
    except Exception as e:
        logger.error(f"Table creation error: {e}", exc_info=True)

def create_phrases_table(chat_id: int):
    """Create phrases table for chat if not exists"""
    table_name = safe_table_name(chat_id, "phrases")
    
    try:
        with sqlite3.connect(DB_NAME) as conn:
            conn.execute(f"""
                CREATE TABLE IF NOT EXISTS "{table_name}" (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    phrase TEXT NOT NULL,
                    meaning_en TEXT NOT NULL,
                    meaning_ru TEXT NOT NULL,
                    UNIQUE(phrase, meaning_en, meaning_ru)
                )
            """)
        logger.info(f"Created phrases table for chat {chat_id}: {table_name}")
    except Exception as e:
        logger.error(f"Phrases table creation error: {e}", exc_info=True)

def get_active_chats():
    """Retrieve all group chats with non-empty word or phrase tables"""
    active_chats = []
    try:
        with sqlite3.connect(DB_NAME) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
            tables = cursor.fetchall()
            
            chat_ids = set()
            
            for table in tables:
                table_name = table[0]

                if table_name.startswith("chat_") and table_name.endswith("_words"):
                    chat_id_str = table_name.replace("chat_", "").replace("_words", "")
                    try:
                        chat_id = int(chat_id_str)
                        if chat_id > 0:
                            chat_id = -chat_id  # Convert to negative ID for groups

                        cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
                        if cursor.fetchone()[0] > 0:
                            chat_ids.add(chat_id)
                    except ValueError:
                        continue

                elif table_name.startswith("chat_") and table_name.endswith("_phrases"):
                    chat_id_str = table_name.replace("chat_", "").replace("_phrases", "")
                    try:
                        chat_id = int(chat_id_str)
                        if chat_id > 0:
                            chat_id = -chat_id  # Convert to negative ID for groups

                        cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
                        if cursor.fetchone()[0] > 0:
                            chat_ids.add(chat_id)
                    except ValueError:
                        continue
            
            active_chats = list(chat_ids)
    
    except Exception as e:
        logger.error(f"Active chats error: {e}")
    
    return active_chats

def get_random_words(chat_id: int, count=5):
    """Retrieve random words from chat's table"""
    table_name = safe_table_name(chat_id, "words")
    words = []
    
    try:
        with sqlite3.connect(DB_NAME) as conn:
            cursor = conn.cursor()
            cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
            total_words = cursor.fetchone()[0]
            
            if total_words == 0:
                return []
            
            if total_words <= count:
                cursor.execute(f'SELECT word FROM "{table_name}"')
                words = [row[0] for row in cursor.fetchall()]
            else:
                cursor.execute(f'SELECT word FROM "{table_name}" ORDER BY RANDOM() LIMIT {count}')
                words = [row[0] for row in cursor.fetchall()]
    
    except Exception as e:
        logger.error(f"Word retrieval error for chat {chat_id}: {e}")
    
    return words

def add_words_to_table(chat_id: int, words: list) -> int:
    """Add words to chat table, ignore duplicates"""
    table_name = safe_table_name(chat_id, "words")
    added_count = 0
    
    try:
        with sqlite3.connect(DB_NAME) as conn:
            cursor = conn.cursor()
            
            # Verify table exists
            cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}'")
            if not cursor.fetchone():
                logger.warning(f"Table {table_name} missing! Creating...")
                create_chat_table(chat_id)
            
            # Insert words
            for word in words:
                clean_word = word.strip()
                if not clean_word:
                    continue
                
                try:
                    cursor.execute(f'INSERT INTO "{table_name}" (word) VALUES (?)', (clean_word,))
                    added_count += 1
                except sqlite3.IntegrityError:
                    pass  # Duplicate handling
                except Exception as e:
                    logger.error(f"Word insertion error '{clean_word}': {e}")
            
            conn.commit()
        
        logger.info(f"Added {added_count}/{len(words)} words to chat {chat_id}")
        return added_count
        
    except Exception as e:
        logger.error(f"Critical word addition error: {e}", exc_info=True)
        return 0

def add_phrases_to_table(chat_id: int, phrases: list) -> int:
    """Add phrases to chat table, ignore duplicates"""
    table_name = safe_table_name(chat_id, "phrases")
    added_count = 0
    
    try:
        with sqlite3.connect(DB_NAME) as conn:
            cursor = conn.cursor()
            
            # Verify table exists
            cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}'")
            if not cursor.fetchone():
                logger.warning(f"Table {table_name} missing! Creating...")
                create_phrases_table(chat_id)
            
            # Insert phrases
            for phrase, meaning_en, meaning_ru in phrases:
                try:
                    cursor.execute(
                        f'INSERT INTO "{table_name}" (phrase, meaning_en, meaning_ru) VALUES (?, ?, ?)',
                        (phrase, meaning_en, meaning_ru)
                    )
                    added_count += 1
                except sqlite3.IntegrityError:
                    pass  # Duplicate handling
                except Exception as e:
                    logger.error(f"Phrase insertion error '{phrase}': {e}")
            
            conn.commit()
        
        logger.info(f"Added {added_count}/{len(phrases)} phrases to chat {chat_id}")
        return added_count
        
    except Exception as e:
        logger.error(f"Critical phrase addition error: {e}", exc_info=True)
        return 0

def get_four_random_phrases_with_options(chat_id: int):
    """Get four different random phrases with answer options (2 EN + 2 RU)"""
    table_name = safe_table_name(chat_id, "phrases")
    
    try:
        with sqlite3.connect(DB_NAME) as conn:
            cursor = conn.cursor()
            
            # Check total phrases
            cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
            total = cursor.fetchone()[0]
            
            # Need at least 4 phrases for unique questions
            if total < 4:
                return None, None, None, None
            
            # Get four different random phrases
            cursor.execute(
                f'SELECT id, phrase, meaning_en, meaning_ru FROM "{table_name}" ORDER BY RANDOM() LIMIT 4'
            )
            rows = cursor.fetchall()
            
            if len(rows) < 4:
                return None, None, None, None
            
            results = []
            
            for row in rows:
                phrase_id, phrase, meaning_en, meaning_ru = row
                
                # For EN quiz: correct is meaning_en, wrongs are other EN meanings
                cursor.execute(
                    f'SELECT meaning_en FROM "{table_name}" WHERE id != ? ORDER BY RANDOM() LIMIT 3',
                    (phrase_id,)
                )
                wrong_en = [r[0] for r in cursor.fetchall()]
                options_en = wrong_en + [meaning_en]
                random.shuffle(options_en)
                correct_en_id = options_en.index(meaning_en)
                
                # For RU quiz: correct is meaning_ru, wrongs are other RU meanings
                cursor.execute(
                    f'SELECT meaning_ru FROM "{table_name}" WHERE id != ? ORDER BY RANDOM() LIMIT 3',
                    (phrase_id,)
                )
                wrong_ru = [r[0] for r in cursor.fetchall()]
                options_ru = wrong_ru + [meaning_ru]
                random.shuffle(options_ru)
                correct_ru_id = options_ru.index(meaning_ru)
                
                results.append({
                    'phrase': phrase,
                    'en': {
                        'options': options_en,
                        'correct_id': correct_en_id
                    },
                    'ru': {
                        'options': options_ru,
                        'correct_id': correct_ru_id
                    }
                })
            
            # Return 4 different phrases: 2 for EN quizzes, 2 for RU quizzes
            return results[0], results[1], results[2], results[3]
            
    except Exception as e:
        logger.error(f"Four phrases retrieval error for chat {chat_id}: {e}")
        return None, None, None, None

async def send_random_words(context: ContextTypes.DEFAULT_TYPE):
    """Send random words and 4 quizzes (2 EN + 2 RU) to all active group chats"""
    logger.info("Starting daily word distribution")
    active_chats = get_active_chats()
    
    if not active_chats:
        logger.info("No active group chats found")
        return
    
    logger.info(f"Found {len(active_chats)} active group chats")
    
    for chat_id in active_chats:
        try:
            # Only send to group chats (negative IDs)
            if chat_id > 0:
                logger.info(f"Skipping personal chat {chat_id}")
                continue
            
            words = get_random_words(chat_id)
            if words:
                message = "📚 Words to revise:\n\n"
                for i, word in enumerate(words, 1):
                    message += f"{i}. {word}\n"
                
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=message
                )
                logger.info(f"Sent {len(words)} words to group chat {chat_id}")
                await asyncio.sleep(0.5)
            else:
                logger.info(f"No words for chat {chat_id}, skipping word list")
            
            phrase1, phrase2, phrase3, phrase4 = get_four_random_phrases_with_options(chat_id)
            
            if phrase1:
                await context.bot.send_poll(
                    chat_id=chat_id,
                    question=f"🇬🇧 What does this phrase mean: \"{phrase1['phrase']}\"?",
                    options=phrase1['en']['options'],
                    type=Poll.QUIZ,
                    correct_option_id=phrase1['en']['correct_id'],
                    is_anonymous=True
                )
                logger.info(f"Sent EN quiz 1 to chat {chat_id}")
                await asyncio.sleep(0.5)
            
            if phrase2:
                await context.bot.send_poll(
                    chat_id=chat_id,
                    question=f"🇬🇧 What does this phrase mean: \"{phrase2['phrase']}\"?",
                    options=phrase2['en']['options'],
                    type=Poll.QUIZ,
                    correct_option_id=phrase2['en']['correct_id'],
                    is_anonymous=True
                )
                logger.info(f"Sent EN quiz 2 to chat {chat_id}")
                await asyncio.sleep(0.5)
            
            if phrase3:
                await context.bot.send_poll(
                    chat_id=chat_id,
                    question=f"🇷🇺 Что означает эта фраза: \"{phrase3['phrase']}\"?",
                    options=phrase3['ru']['options'],
                    type=Poll.QUIZ,
                    correct_option_id=phrase3['ru']['correct_id'],
                    is_anonymous=True
                )
                logger.info(f"Sent RU quiz 1 to chat {chat_id}")
                await asyncio.sleep(0.5)
            
            if phrase4:
                await context.bot.send_poll(
                    chat_id=chat_id,
                    question=f"🇷🇺 Что означает эта фраза: \"{phrase4['phrase']}\"?",
                    options=phrase4['ru']['options'],
                    type=Poll.QUIZ,
                    correct_option_id=phrase4['ru']['correct_id'],
                    is_anonymous=True
                )
                logger.info(f"Sent RU quiz 2 to chat {chat_id}")
            
            await asyncio.sleep(0.5)
            
        except Exception as e:
            logger.error(f"Message send error to chat {chat_id}: {e}")

async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /start command in private chats"""
    user = update.effective_user
    logger.info(f"User {user.id} started bot")
    await update.message.reply_text(
        f"Привет {user.first_name}! Я бот для работы с группами.\n\n"
        "Добавь меня в группу, и я буду автоматически сохранять слова из сообщений "
        "с пометкой #WordsToLearn и фразы из сообщений с пометкой #WordsToPractice.\n\n"
        "Каждый день в 12:00 по МСК я буду отправлять 5 случайных слов для повторения "
        "и два опроса с фразами!"
    )

async def test_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Test daily distribution immediately"""
    # Проверяем, что команду вызвал админ/владелец в личке (опционально)
    if update.effective_chat.type != "private":
        return
    
    await update.message.reply_text("🔄 Запускаю тестовую рассылку...")
    await send_random_words(context)
    await update.message.reply_text("✅ Тестовая рассылка завершена!")

async def handle_chat_addition(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Process bot being added to chats"""
    if update.my_chat_member:
        change = update.my_chat_member
        new_status = change.new_chat_member.status
        
        if new_status in ["member", "administrator"]:
            chat = change.chat
            chat_id = chat.id
            chat_name = chat.title or "this chat"
            
            logger.info(f"Bot added to chat: {chat_id} ({chat_name})")
            
            # Only create tables for group chats
            if chat_id < 0:
                create_chat_table(chat_id)
                create_phrases_table(chat_id)
            else:
                logger.info(f"Skipping table creation for personal chat {chat_id}")

async def handle_word_messages(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Process messages with #WordsToLearn or #WordsToPractice tags"""
    message = update.message
    if not message or not message.text:
        return
        
    chat_id = message.chat_id
    text = message.text.strip()
    user_id = message.from_user.id
    
    # Only process messages from group chats
    if chat_id > 0:
        logger.info(f"Ignoring message from personal chat {chat_id}")
        return
    
    # Log all messages for debugging
    logger.debug(f"Received message in group {chat_id}: {text[:50]}...")
    
    # Check for #WordsToLearn tag
    if re.search(r'^\s*#WordsToLearn\b', text, re.IGNORECASE):
        # Extract words
        lines = text.split('\n')
        words = []
        found_hashtag = False
        
        for line in lines:
            clean_line = line.strip()
            if not clean_line:
                continue
                
            if "#WordsToLearn" in clean_line:
                found_hashtag = True
                continue
                
            if found_hashtag:
                words.append(clean_line)
        
        if not words:
            logger.info(f"Empty word message from {user_id} in {chat_id}")
            return
            
        # Add to database
        added_count = add_words_to_table(chat_id, words)
        logger.info(f"Processed message: added {added_count} words in group chat {chat_id}")
        return
    
    # Check for #WordsToPractice tag
    if re.search(r'^\s*#WordsToPractice\b', text, re.IGNORECASE):
        # Extract phrases
        lines = text.split('\n')
        phrases = []
        found_hashtag = False
        
        for line in lines:
            clean_line = line.strip()
            if not clean_line:
                continue
                
            if "#WordsToPractice" in clean_line:
                found_hashtag = True
                continue
                
            if found_hashtag:
                # Parse format: <phrase> = <meaning_en> | <meaning_ru>
                match = re.match(r'^(.+?)\s*=\s*(.+?)\s*\|\s*(.+?)$', clean_line)
                if match:
                    phrase = match.group(1).strip()
                    meaning_en = match.group(2).strip()
                    meaning_ru = match.group(3).strip()
                    phrases.append((phrase, meaning_en, meaning_ru))
                else:
                    logger.warning(f"Invalid phrase format in line: {clean_line}")
        
        if not phrases:
            logger.info(f"No valid phrases found in message from {user_id} in {chat_id}")
            return
            
        # Add to database
        added_count = add_phrases_to_table(chat_id, phrases)
        logger.info(f"Processed message: added {added_count} phrases in group chat {chat_id}")
        return

def main() -> None:
    """Launch the bot"""
    TOKEN = load_config()
    db_path = os.path.abspath(DB_NAME)
    logger.info(f"Using database: {db_path}")
    
    if not os.path.exists(DB_NAME):
        logger.warning("Creating new database file")
    
    init_database()
    
    try:
        # Create application with job queue support
        application = Application.builder().token(TOKEN).build()
        
        # Verify job queue availability
        if not application.job_queue:
            logger.critical("Job queue not initialized! Make sure you installed with: pip install \"python-telegram-bot[job-queue]\"")
            sys.exit(1)
            
        # Register handlers
        application.add_handler(CommandHandler("start", start_command))
        application.add_handler(CommandHandler("test", test_command))
        application.add_handler(ChatMemberHandler(handle_chat_addition))
        
        # Fixed message handler - removed ChatType filter
        application.add_handler(MessageHandler(
            filters.TEXT & ~filters.COMMAND, 
            handle_word_messages
        ))
        
        # Schedule daily word distribution at 12:00 Moscow time (UTC+3)
        # Create time object for 12:00 in Moscow timezone
        moscow_time = time(hour=12, minute=0, tzinfo=MOSCOW_TIMEZONE)
        
        application.job_queue.run_daily(
            callback=send_random_words,
            time=moscow_time,
            days=(0, 1, 2, 3, 4, 5, 6),  # Every day of the week
            name="daily_word_distribution"
        )
        logger.info(f"Scheduled daily word distribution at 12:00 Moscow time (UTC+3)")
        
        # Start polling
        logger.info("Bot starting")
        application.run_polling()
        
    except Exception as e:
        logger.critical(f"Bot initialization failed: {e}", exc_info=True)
        sys.exit(1)

if __name__ == '__main__':
    main()