import os
import asyncio
import logging
import signal
from datetime import datetime
import aiohttp
import ssl
from decimal import Decimal
from dotenv import load_dotenv
from telegram import Update, BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, ForceReply
from telegram.ext import Application, CommandHandler, ContextTypes, CallbackQueryHandler, MessageHandler, filters
from pybit.unified_trading import HTTP
import json
import time
from urllib3.exceptions import ProtocolError
from http.client import RemoteDisconnected
import requests.exceptions
from typing import Dict

# Настройка логирования
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# Загрузка переменных окружения
load_dotenv()

# Конфигурация API ключей
BYBIT_API_KEY = os.getenv('BYBIT_API_KEY')
BYBIT_API_SECRET = os.getenv('BYBIT_API_SECRET')
TELEGRAM_BOT_TOKEN = os.getenv('TELEGRAM_BOT_TOKEN')
ETHERSCAN_API_KEY = os.getenv('ETHERSCAN_API_KEY')

# Минимальный размер ордера для отслеживания (в USDT)
MIN_ORDER_SIZE = 100_000

# Интервал проверки в секундах
CHECK_INTERVAL = 300  # 5 минут

# Настройки повторных попыток
MAX_RETRIES = 3
RETRY_DELAY = 5  # секунд

# Etherscan API URL
ETHERSCAN_API_URL = "https://api.etherscan.io/api"

# DEXScreener API URL
DEXSCREENER_API_URL = "https://api.dexscreener.com/latest"

# Команды бота
BOT_COMMANDS = [
    BotCommand("/start", "🚀 Запустить бота и показать информацию"),
    BotCommand("/check", "🔍 Одноразовая проверка крупных ордеров на Bybit"),
    BotCommand("/monitor", "📊 Запустить постоянный мониторинг Bybit"),
    BotCommand("/stop", "🛑 Остановить мониторинг"),
    BotCommand("/help", "❓ Показать справку по командам"),
    BotCommand("/eth_check", "🔍 Проверить крупные транзакции в Ethereum"),
    BotCommand("/eth_monitor", "📊 Запустить мониторинг Ethereum транзакций"),
    BotCommand("/dex_check", "🔍 Проверить крупные ордера на DEX"),
    BotCommand("/dex_monitor", "📊 Запустить мониторинг DEX ордеров"),
    BotCommand("/set_min_size", "💰 Установить минимальный размер ордера"),
    BotCommand("/stop", "STOP")
]

def create_bybit_session():
    """Создание сессии Bybit с настройками"""
    return HTTP(
        testnet=False,
        api_key=BYBIT_API_KEY,
        api_secret=BYBIT_API_SECRET
    )

# Инициализация клиента Bybit
session = create_bybit_session()

# Словарь для хранения активных мониторингов для каждого чата
active_monitors = {}

# Словарь для отслеживания последнего проверенного блока Ethereum
last_checked_block = {}

# Словарь для хранения активных задач мониторинга
monitoring_tasks: Dict[int, asyncio.Task] = {}

sent_pairs = set()

async def get_eth_price():
    """Получение текущей цены ETH в USD"""
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    connector = aiohttp.TCPConnector(ssl=ssl_context)
    async with aiohttp.ClientSession(connector=connector) as session:
        async with session.get(
            f"{ETHERSCAN_API_URL}?module=stats&action=ethprice&apikey={ETHERSCAN_API_KEY}"
        ) as response:
            data = await response.json()
            if data["status"] == "1":
                return float(data["result"]["ethusd"])
            return None

async def get_latest_block():
    """Получение номера последнего блока"""
    ssl_context = ssl.create_default_context()
    ssl_context.check_hostname = False
    ssl_context.verify_mode = ssl.CERT_NONE
    
    connector = aiohttp.TCPConnector(ssl=ssl_context)
    async with aiohttp.ClientSession(connector=connector) as session:
        async with session.get(
            f"{ETHERSCAN_API_URL}?module=proxy&action=eth_blockNumber&apikey={ETHERSCAN_API_KEY}"
        ) as response:
            data = await response.json()
            if data["result"]:
                return int(data["result"], 16)
            return None

async def check_eth_transactions(update: Update, context: ContextTypes.DEFAULT_TYPE, is_monitoring=False):
    """Проверка крупных транзакций в Ethereum за последний час"""
    try:
        if not is_monitoring:
            await update.message.reply_text('🔍 Начинаю поиск крупных транзакций в Ethereum за последний час...')

        eth_price = await get_eth_price()
        if eth_price is None:
            raise Exception("Не удалось получить цену ETH")

        # Получаем временную метку для часа назад
        current_time = int(time.time())
        hour_ago = current_time - 3600  # 3600 секунд = 1 час

        # Получаем последний блок
        latest_block = await get_latest_block()
        if latest_block is None:
            raise Exception("Не удалось получить номер последнего блока")

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        
        connector = aiohttp.TCPConnector(ssl=ssl_context)
        async with aiohttp.ClientSession(connector=connector) as session:
            # Используем API для получения последних блоков
            blocks_to_check = []
            current_block = latest_block

            # Получаем информацию о последних блоках, пока не дойдем до блока часовой давности
            while len(blocks_to_check) < 100:  # Ограничиваем количество блоков для проверки
                async with session.get(
                    f"{ETHERSCAN_API_URL}?module=block&action=getblockreward"
                    f"&blockno={current_block}&apikey={ETHERSCAN_API_KEY}"
                ) as response:
                    block_data = await response.json()
                    if block_data["status"] == "1":
                        timestamp = int(block_data["result"]["timeStamp"])
                        if timestamp < hour_ago:
                            break
                        blocks_to_check.append(current_block)
                        current_block -= 1
                    await asyncio.sleep(0.2)  # Задержка между запросами

            whale_txs = []

            # Проверяем транзакции в каждом блоке
            for block_number in blocks_to_check:
                async with session.get(
                    f"{ETHERSCAN_API_URL}?module=proxy&action=eth_getBlockByNumber"
                    f"&tag=0x{block_number:x}&boolean=true&apikey={ETHERSCAN_API_KEY}"
                ) as response:
                    block_data = await response.json()
                    if "result" in block_data and block_data["result"]:
                        transactions = block_data["result"].get("transactions", [])
                        
                        for tx in transactions:
                            # Конвертируем значение из wei в ETH
                            value_wei = int(tx["value"], 16)
                            value_eth = Decimal(value_wei) / Decimal("1000000000000000000")
                            # Конвертируем в USD
                            value_usd = float(value_eth) * eth_price

                            if value_usd >= MIN_ORDER_SIZE:
                                whale_txs.append({
                                    "hash": tx["hash"],
                                    "from": tx["from"],
                                    "to": tx["to"],
                                    "value_eth": float(value_eth),
                                    "value_usd": value_usd,
                                    "block": block_number,
                                    "timestamp": datetime.fromtimestamp(current_time).strftime("%Y-%m-%d %H:%M:%S")
                                })
                    
                    await asyncio.sleep(0.2)  # Задержка между запросами

            if whale_txs:
                for tx in whale_txs:
                    # Создаем сокращенные версии хэша и адресов для callback_data
                    short_hash = tx['hash'][:20]  # Берем только первые 20 символов хэша
                    short_from = tx['from'][:20]  # Берем только первые 20 символов адреса
                    short_to = tx['to'][:20]      # Берем только первые 20 символов адреса

                    message = (
                        f"🐋 Крупная Ethereum транзакция:\n\n"
                        f"Hash: <code>{tx['hash']}</code>\n"
                        f"От: <code>{tx['from']}</code>\n"
                        f"Кому: <code>{tx['to']}</code>\n"
                        f"Сумма: {tx['value_eth']:.2f} ETH (${tx['value_usd']:,.2f})\n"
                        f"Блок: {tx['block']}\n"
                        f"Время: {tx['timestamp']}\n"
                        f"Ссылка: https://etherscan.io/tx/{tx['hash']}"
                    )

                    # Создаем инлайн кнопки для копирования значений
                    keyboard = [
                        [
                            InlineKeyboardButton("Hash", callback_data=f"h_{short_hash}"),
                            InlineKeyboardButton("From", callback_data=f"f_{short_from}"),
                            InlineKeyboardButton("To", callback_data=f"t_{short_to}")
                        ]
                    ]
                    reply_markup = InlineKeyboardMarkup(keyboard)
                    await update.message.reply_text(message, reply_markup=reply_markup, parse_mode='HTML')
            else:
                if not is_monitoring:
                    message = f"🔍 Поиск завершен\nКрупных транзакций за последний час не обнаружено\nПроверено блоков: {len(blocks_to_check)}"
                    await update.message.reply_text(message)
                else:
                    return

            # Добавляем задержку между запросами при мониторинге
            if is_monitoring:
                await asyncio.sleep(1)

    except Exception as e:
        error_message = f"Произошла ошибка при проверке Ethereum транзакций: {str(e)}"
        logger.error(error_message)
        if not is_monitoring:
            await update.message.reply_text(error_message)

async def button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик нажатий на инлайн кнопки"""
    query = update.callback_query
    await query.answer("Скопировано в буфер обмена!")
    
    data = query.data
    if data.startswith("h_"):
        hash_value = data[2:]
        await query.message.reply_text(f"Hash скопирован: `{hash_value}`", parse_mode='Markdown')
    elif data.startswith("f_"):
        from_value = data[2:]
        await query.message.reply_text(f"Адрес отправителя скопирован: `{from_value}`", parse_mode='Markdown')
    elif data.startswith("t_"):
        to_value = data[2:]
        await query.message.reply_text(f"Адрес получателя скопирован: `{to_value}`", parse_mode='Markdown')

async def monitor_eth(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Запуск постоянного мониторинга Ethereum транзакций"""
    chat_id = update.effective_chat.id
    
    if chat_id in active_monitors and active_monitors[chat_id]:
        await update.message.reply_text('⚠️ Мониторинг уже запущен')
        return
    
    # Остановка предыдущей задачи, если она существует
    if chat_id in monitoring_tasks:
        monitoring_tasks[chat_id].cancel()
        try:
            await monitoring_tasks[chat_id]
        except asyncio.CancelledError:
            pass
    
    active_monitors[chat_id] = True
    await update.message.reply_text('🔄 Запущен постоянный мониторинг Ethereum транзакций')
    
    # Создание новой задачи мониторинга
    task = asyncio.create_task(run_eth_monitoring(update, context, chat_id))
    monitoring_tasks[chat_id] = task

async def run_eth_monitoring(update: Update, context: ContextTypes.DEFAULT_TYPE, chat_id: int):
    """Фоновая задача мониторинга Ethereum"""
    try:
        while active_monitors.get(chat_id, False):
            await check_eth_transactions(update, context, is_monitoring=True)
            await asyncio.sleep(CHECK_INTERVAL)
    except asyncio.CancelledError:
        logger.info(f"Мониторинг Ethereum остановлен для чата {chat_id}")
    except Exception as e:
        logger.error(f"Ошибка в мониторинге Ethereum для чата {chat_id}: {str(e)}")
    finally:
        active_monitors[chat_id] = False

async def monitor_whales(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Запуск постоянного мониторинга Bybit"""
    chat_id = update.effective_chat.id
    
    if chat_id in active_monitors and active_monitors[chat_id]:
        await update.message.reply_text('⚠️ Мониторинг уже запущен')
        return
    
    # Остановка предыдущей задачи, если она существует
    if chat_id in monitoring_tasks:
        monitoring_tasks[chat_id].cancel()
        try:
            await monitoring_tasks[chat_id]
        except asyncio.CancelledError:
            pass
    
    active_monitors[chat_id] = True
    await update.message.reply_text('🔄 Запущен постоянный мониторинг крупных ордеров')
    
    # Создание новой задачи мониторинга
    task = asyncio.create_task(run_bybit_monitoring(update, context, chat_id))
    monitoring_tasks[chat_id] = task

async def run_bybit_monitoring(update: Update, context: ContextTypes.DEFAULT_TYPE, chat_id: int):
    """Фоновая задача мониторинга Bybit"""
    try:
        while active_monitors.get(chat_id, False):
            await check_whales(update, context, is_monitoring=True)
            await asyncio.sleep(CHECK_INTERVAL)
    except asyncio.CancelledError:
        logger.info(f"Мониторинг Bybit остановлен для чата {chat_id}")
    except Exception as e:
        logger.error(f"Ошибка в мониторинге Bybit для чата {chat_id}: {str(e)}")
    finally:
        active_monitors[chat_id] = False

async def make_request_with_retry(func, *args, **kwargs):
    """Выполнение запроса с повторными попытками при ошибках"""
    for attempt in range(MAX_RETRIES):
        try:
            return func(*args, **kwargs)
        except (ConnectionError, RemoteDisconnected, ProtocolError, 
                requests.exceptions.RequestException) as e:
            if attempt == MAX_RETRIES - 1:
                raise
            logger.warning(f"Попытка {attempt + 1} не удалась: {str(e)}. Повторная попытка через {RETRY_DELAY} секунд...")
            await asyncio.sleep(RETRY_DELAY)
            # Пересоздаем сессию при ошибке соединения
            global session
            session = create_bybit_session()

async def setup_commands(application: Application):
    """Настройка команд бота"""
    await application.bot.set_my_commands(BOT_COMMANDS)

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показать справку по командам"""
    help_text = "📖 Доступные команды:\n\n"
    for cmd in BOT_COMMANDS:
        help_text += f"{cmd.command} - {cmd.description}\n"
    await update.message.reply_text(help_text)

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик команды /start"""
    welcome_text = (
        "👋 Привет! Я бот для отслеживания крупных ордеров на Bybit.\n\n"
        "🔍 Я отслеживаю ордера от 10 миллионов USDT и сообщаю о них.\n\n"
        "📖 Доступные команды:\n"
    )
    for cmd in BOT_COMMANDS:
        welcome_text += f"{cmd.command} - {cmd.description}\n"
    
    await update.message.reply_text(welcome_text)

async def stop_monitoring(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Остановка мониторинга"""
    chat_id = update.effective_chat.id
    if chat_id in active_monitors:
        active_monitors[chat_id] = False
        if chat_id in monitoring_tasks:
            monitoring_tasks[chat_id].cancel()
            try:
                await monitoring_tasks[chat_id]
            except asyncio.CancelledError:
                pass
            del monitoring_tasks[chat_id]
        await update.message.reply_text('🛑 Мониторинг остановлен')
    else:
        await update.message.reply_text('❌ Мониторинг не был запущен')

async def check_whales(update: Update, context: ContextTypes.DEFAULT_TYPE, is_monitoring=False):
    """Проверка крупных ордеров"""
    try:
        if not is_monitoring:
            await update.message.reply_text('🔍 Начинаю поиск крупных ордеров...')
        
        # Получение списка всех торговых пар с повторными попытками
        result = await make_request_with_retry(
            session.get_instruments_info,
            category="spot"
        )
        symbols = result["result"]["list"]
        
        whale_orders = []
        
        for symbol in symbols:
            symbol_name = symbol["symbol"]
            try:
                # Получение ордербука с повторными попытками
                result = await make_request_with_retry(
                    session.get_orderbook,
                    category="spot",
                    symbol=symbol_name
                )
                orderbook = result["result"]
                
                # Проверка бидов
                for bid in orderbook["b"]:
                    price = float(bid[0])
                    size = float(bid[1])
                    value = price * size
                    if value >= MIN_ORDER_SIZE:
                        whale_orders.append({
                            "symbol": symbol_name,
                            "side": "BUY",
                            "price": price,
                            "size": size,
                            "value_usdt": value
                        })
                
                # Проверка асков
                for ask in orderbook["a"]:
                    price = float(ask[0])
                    size = float(ask[1])
                    value = price * size
                    if value >= MIN_ORDER_SIZE:
                        whale_orders.append({
                            "symbol": symbol_name,
                            "side": "SELL",
                            "price": price,
                            "size": size,
                            "value_usdt": value
                        })
                
                # Небольшая задержка между запросами к API
                await asyncio.sleep(0.2)
                
            except Exception as e:
                logger.error(f"Error processing {symbol_name}: {str(e)}")
                continue
        
        current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        if whale_orders:
            message = f"🐋 Обнаружены крупные ордера (время: {current_time}):\n\n"
            for order in whale_orders:
                message += (
                    f"Пара: {order['symbol']}\n"
                    f"Сторона: {'🟢 ПОКУПКА' if order['side'] == 'BUY' else '🔴 ПРОДАЖА'}\n"
                    f"Цена: {order['price']:.8f}\n"
                    f"Объём: {order['size']:.8f}\n"
                    f"Стоимость: ${order['value_usdt']:,.2f}\n"
                    f"-------------------\n"
                )
        else:
            if not is_monitoring:
                message = f"🔍 Поиск завершен ({current_time})\nКрупных ордеров не обнаружено"
            else:
                return  # В режиме мониторинга не отправляем пустые сообщения
        
        # Отправка сообщения частями, если оно слишком длинное
        if len(message) > 4096:
            for i in range(0, len(message), 4096):
                await update.message.reply_text(message[i:i+4096])
        else:
            await update.message.reply_text(message)
            
    except Exception as e:
        error_message = f"Произошла ошибка: {str(e)}"
        logger.error(error_message)
        if not is_monitoring:
            await update.message.reply_text(error_message)

async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик ошибок"""
    logger.error(f"Update {update} caused error {context.error}")
    if update:
        await update.message.reply_text("Произошла ошибка при обработке запроса.")

async def check_dex_orders(update: Update, context: ContextTypes.DEFAULT_TYPE, is_monitoring=False):
    """Проверка крупных ордеров на DEX"""
    try:
        if not is_monitoring:
            await update.message.reply_text('🔍 Начинаю поиск крупных ордеров на DEX...')

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        
        connector = aiohttp.TCPConnector(ssl=ssl_context)
        async with aiohttp.ClientSession(connector=connector) as session:
            whale_orders = []
            total_pairs_checked = 0

            # Список стейблкоинов для исключения
            stablecoins = ["USDT", "USDC", "DAI", "BUSD", "TUSD", "USD", "USDT.e", "USDC.e", "USDt", "USDc"]

            # Список популярных токенов для мониторинга
            tokens_to_check = [
                "ETH",
                "USDT",
                "USDC",
                "WBTC",
                "SOL",
                "MATIC",
                "LINK",
                "UNI",
                "AAVE",
                "DAI",
                "AVAX",
                "DOT",
                "ADA",
                "BTC"
            ]

            for token in tokens_to_check:
                try:
                    # Используем правильный эндпоинт для поиска пар
                    url = f"{DEXSCREENER_API_URL}/dex/search?q={token}"
                    print(f"\n🔍 Проверяю токен: {token}")
                    print(f"URL запроса: {url}")
                    
                    async with session.get(url) as response:
                        if response.status == 200:
                            data = await response.json()
                            if data and "pairs" in data:
                                pairs = data["pairs"]
                                print(f"Найдено пар: {len(pairs)}")
                                
                                for pair_data in pairs:
                                    try:
                                        # Проверяем наличие базовых данных
                                        if not pair_data.get("pairAddress"):
                                            print("Пропущена пара - нет адреса пары")
                                            continue
                                            
                                        if not pair_data.get("baseToken") or not pair_data.get("quoteToken"):
                                            print("Пропущена пара - нет данных о токенах")
                                            continue

                                        # Получаем данные о паре
                                        pair_address = pair_data["pairAddress"]
                                        base_token = pair_data["baseToken"].get("symbol", "")
                                        quote_token = pair_data["quoteToken"].get("symbol", "")

                                        # Пропускаем пары, где оба токена являются стейблкоинами
                                        if base_token in stablecoins and quote_token in stablecoins:
                                            print(f"Пропущена пара - оба токена стейблкоины: {base_token}/{quote_token}")
                                            continue

                                        price_usd = float(pair_data.get("priceUsd", 0))
                                        
                                        # Получаем объемы торгов
                                        volume_24h = float(pair_data.get("volume", {}).get("h24", 0))
                                        volume_1h = float(pair_data.get("volume", {}).get("h1", 0))
                                        
                                        # Получаем количество транзакций
                                        txns_1h = pair_data.get("txns", {}).get("h1", {})
                                        buys_1h = txns_1h.get("buys", 0)
                                        sells_1h = txns_1h.get("sells", 0)
                                        
                                        print(f"\nПара: {base_token}/{quote_token}")
                                        print(f"Адрес пары: {pair_address}")
                                        print(f"Цена: ${price_usd:.8f}")
                                        print(f"Объем за час: ${volume_1h:,.2f}")
                                        print(f"Объем за 24ч: ${volume_24h:,.2f}")
                                        print(f"Транзакции за час: {buys_1h} покупок, {sells_1h} продаж")
                                        
                                        # Если есть активная торговля и большой объем
                                        if volume_1h >= MIN_ORDER_SIZE and (buys_1h > 0 or sells_1h > 0):
                                            # Создаем уникальный ключ для пары
                                            pair_key = f"{base_token}/{quote_token}_{pair_address}"

                                            # Проверяем, не отправляли ли мы уже эту пару
                                            if pair_key not in sent_pairs:
                                                whale_orders.append({
                                                    "pair": pair_address,
                                                    "base_token": base_token,
                                                    "quote_token": quote_token,
                                                    "price_usd": price_usd,
                                                    "volume_1h": volume_1h,
                                                    "volume_24h": volume_24h,
                                                    "buys_1h": buys_1h,
                                                    "sells_1h": sells_1h,
                                                    "dex": pair_data.get("dexId", ""),
                                                    "url": pair_data.get("url", "")
                                                })
                                                sent_pairs.add(pair_key)
                                                print(f"⚠️ Найдена активная пара с большим объемом!")

                                        total_pairs_checked += 1
                                        await asyncio.sleep(0.2)  # Задержка между запросами
                                    except Exception as e:
                                        print(f"Ошибка при обработке пары: {str(e)}")
                                        continue
                        else:
                            print(f"❌ Ошибка API для токена {token}: {response.status}")
                    await asyncio.sleep(0.2)  # Задержка между запросами токенов
                except Exception as e:
                    print(f"❌ Ошибка при запросе данных для токена {token}: {str(e)}")
                    continue

            if whale_orders:
                # Сортируем пары по объему (самые активные первыми)
                whale_orders.sort(key=lambda x: x["volume_1h"], reverse=True)
                
                for order in whale_orders:
                    message = (
                        f"🐋 Активная пара на DEX:\n\n"
                        f"Пара: {order['base_token']}/{order['quote_token']}\n"
                        f"DEX: {order['dex']}\n"
                        f"Цена: ${order['price_usd']:.8f}\n"
                        f"Объём за час: ${order['volume_1h']:,.2f}\n"
                        f"Объём за 24ч: ${order['volume_24h']:,.2f}\n"
                        f"Транзакции за час: {order['buys_1h']} покупок, {order['sells_1h']} продаж\n"
                        f"Ссылка: {order['url']}"
                    )

                    # Создаем инлайн кнопки для копирования значений
                    keyboard = [
                        [
                            InlineKeyboardButton("Pair", callback_data=f"p_{order['pair'][:20]}"),
                            InlineKeyboardButton("URL", callback_data=f"u_{order['url'][:20]}")
                        ]
                    ]
                    reply_markup = InlineKeyboardMarkup(keyboard)
                    await update.message.reply_text(message, reply_markup=reply_markup)
            else:
                if not is_monitoring:
                    await update.message.reply_text(f'🔍 Поиск завершен\nПроверено пар: {total_pairs_checked}\nАктивных пар с большим объемом на DEX не обнаружено')
                else:
                    return

            if is_monitoring:
                await asyncio.sleep(1)

    except Exception as e:
        error_message = f"Произошла ошибка при проверке DEX ордеров: {str(e)}"
        print(f"❌ {error_message}")
        if not is_monitoring:
            await update.message.reply_text(error_message)

async def monitor_dex(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Запуск постоянного мониторинга DEX ордеров"""
    chat_id = update.effective_chat.id
    
    if chat_id in active_monitors and active_monitors[chat_id]:
        await update.message.reply_text('⚠️ Мониторинг уже запущен')
        return
    
    # Остановка предыдущей задачи, если она существует
    if chat_id in monitoring_tasks:
        monitoring_tasks[chat_id].cancel()
        try:
            await monitoring_tasks[chat_id]
        except asyncio.CancelledError:
            pass
    
    active_monitors[chat_id] = True
    await update.message.reply_text('🔄 Запущен постоянный мониторинг DEX ордеров')
    
    # Создание новой задачи мониторинга
    task = asyncio.create_task(run_dex_monitoring(update, context, chat_id))
    monitoring_tasks[chat_id] = task

async def run_dex_monitoring(update: Update, context: ContextTypes.DEFAULT_TYPE, chat_id: int):
    """Фоновая задача мониторинга DEX"""
    try:
        while active_monitors.get(chat_id, False):
            await check_dex_orders(update, context, is_monitoring=True)
            await asyncio.sleep(CHECK_INTERVAL)
    except asyncio.CancelledError:
        logger.info(f"Мониторинг DEX остановлен для чата {chat_id}")
    except Exception as e:
        logger.error(f"Ошибка в мониторинге DEX для чата {chat_id}: {str(e)}")
    finally:
        active_monitors[chat_id] = False

async def set_min_size(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Установка минимального размера ордера"""
    global MIN_ORDER_SIZE
    try:
        await update.message.reply_text(
            f"💰 Текущий минимальный размер ордера: ${MIN_ORDER_SIZE:,.2f}\n\n"
            "Введите новое значение в USDT (например: 100000)",
            reply_markup=ForceReply(selective=True)
        )
        # Сохраняем состояние ожидания ввода
        context.user_data['waiting_for_min_size'] = True
    except Exception as e:
        await update.message.reply_text(f"❌ Произошла ошибка: {str(e)}")

async def handle_text_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик текстовых сообщений"""
    if context.user_data.get('waiting_for_min_size'):
        try:
            new_size = float(update.message.text)
            if new_size <= 0:
                await update.message.reply_text("❌ Размер ордера должен быть больше 0")
                return

            global MIN_ORDER_SIZE
            MIN_ORDER_SIZE = new_size
            await update.message.reply_text(
                f"✅ Минимальный размер ордера успешно изменен на ${MIN_ORDER_SIZE:,.2f}"
            )
            # Сбрасываем состояние ожидания
            context.user_data['waiting_for_min_size'] = False
        except ValueError:
            await update.message.reply_text("❌ Пожалуйста, введите корректное число")
        except Exception as e:
            await update.message.reply_text(f"❌ Произошла ошибка: {str(e)}")

def main():
    """Запуск бота"""
    # Инициализация приложения
    app = Application.builder().token(TELEGRAM_BOT_TOKEN).build()
    
    # Добавление обработчиков команд
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("check", check_whales))
    app.add_handler(CommandHandler("monitor", monitor_whales))
    app.add_handler(CommandHandler("stop", stop_monitoring))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("eth_check", check_eth_transactions))
    app.add_handler(CommandHandler("eth_monitor", monitor_eth))
    app.add_handler(CommandHandler("dex_check", check_dex_orders))
    app.add_handler(CommandHandler("dex_monitor", monitor_dex))
    app.add_handler(CommandHandler("set_min_size", set_min_size))
    
    # Добавляем обработчик текстовых сообщений
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_message))
    
    # Добавляем обработчик callback-запросов
    app.add_handler(CallbackQueryHandler(button_callback))
    
    # Добавление обработчика ошибок
    app.add_error_handler(error_handler)
    
    # Запуск бота
    app.run_polling(allowed_updates=Update.ALL_TYPES)

if __name__ == '__main__':
    main() 