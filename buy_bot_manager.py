# buy_bot_manager_fixed.py

import os
import json
import logging
import asyncio
import aiohttp
import math
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from uuid import UUID
from eth_abi import decode as abi_decode

from dotenv import load_dotenv
from supabase import create_client, Client
from telegram import Bot
from web3 import Web3

# --- Configuration & Setup ---
load_dotenv()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# --- Environment Variables ---
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_KEY")
RPC_URL = os.getenv("ABSTRACT_RPC_URL")

# --- Constants ---
UNISWAP_V2_SWAP_TOPIC = "d78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"
UNISWAP_V3_SWAP_TOPIC = "c42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"

DEXSCREENER_PAIR_API_URL = "https://api.dexscreener.com/token-pairs/v1/abstract/{tokenAddress}"
WETH_ADDRESS = "0x3439153eb7af838ad19d56e1571fbd09333c2809".lower()
USDC_ADDRESS = "0x84A71ccD554Cc1b02749b35d22F684CC8ec987e1".lower()
WETH_USDC_PAIR_ADDRESS = "0x22E77fFe8d3ee3a161f657F235807caF891F5638".lower()

POLLING_INTERVAL_SECONDS = 10
DB_POLL_INTERVAL_SECONDS = 60
PARALLEL_FETCH_CHUNK_SIZE = 5000
MAX_WORKERS = 4  # Reduced to prevent resource exhaustion
PROCESSED_TXS_CACHE_FILE = "buybot_processed_txs.json"
LAST_POLLED_BLOCK_FILE = "buybot_last_polled_block.json"

# --- ABIs ---
MINIMAL_ERC20_ABI = [
    {"constant": True, "inputs": [], "name": "symbol", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "inputs": [], "name": "decimals", "outputs": [{"name": "", "type": "uint8"}], "type": "function"},
    {"constant": True, "inputs": [], "name": "token0", "outputs": [{"internalType": "address", "name": "", "type": "address"}], "stateMutability": "view", "type": "function"},
    {"constant": True, "inputs": [], "name": "token1", "outputs": [{"internalType": "address", "name": "", "type": "address"}], "stateMutability": "view", "type": "function"},
]

MINIMAL_PAIR_ABI = [
    {"constant": True, "inputs": [], "name": "token0", "outputs": [{"internalType": "address", "name": "", "type": "address"}], "stateMutability": "view", "type": "function"},
    {"constant": True, "inputs": [], "name": "token1", "outputs": [{"internalType": "address", "name": "", "type": "address"}], "stateMutability": "view", "type": "function"},
]

UNISWAP_V2_PAIR_ABI = MINIMAL_ERC20_ABI + [
    {"constant": True, "inputs": [], "name": "getReserves", "outputs": [{"internalType": "uint112", "name": "_reserve0", "type": "uint112"}, {"internalType": "uint112", "name": "_reserve1", "type": "uint112"}, {"internalType": "uint32", "name": "_blockTimestampLast", "type": "uint32"}], "stateMutability": "view", "type": "function"},
]

UNISWAP_V3_PAIR_ABI = MINIMAL_ERC20_ABI + [
    {"constant":True,"inputs":[],"name":"slot0","outputs":[{"internalType":"uint160","name":"sqrtPriceX96","type":"uint160"},{"internalType":"int24","name":"tick","type":"int24"},{"internalType":"uint16","name":"observationIndex","type":"uint16"},{"internalType":"uint16","name":"observationCardinality","type":"uint16"},{"internalType":"uint16","name":"observationCardinalityNext","type":"uint16"},{"internalType":"uint8","name":"feeProtocol","type":"uint8"},{"internalType":"bool","name":"unlocked","type":"bool"}],"stateMutability":"view","type":"function"}
]


class ManagedBuyBot:
    """Represents and manages a single user-configured Telegram bot instance."""
    def __init__(self, db_id: UUID, token: str, chat_id: int, config: dict, loop: asyncio.AbstractEventLoop):
        self.id = db_id
        self.bot = Bot(token=token)
        self.chat_id = chat_id
        self.config = config
        self.loop = loop
        
        self.token_to_monitor = config.get("token_to_monitor", "").lower()
        self.min_buy_usd = float(config.get("min_buy_usd", 100))
        self.min_sell_usd = float(config.get("min_sell_usd", 100))
        
        self.pair_address = None
        self.pair_version = None
        self.dexscreener_data = None
        self.quote_token_address = None
        
        logger.info(f"[Bot {self.id}] Instance created for token {self.token_to_monitor}.")

    async def initialize(self, session: aiohttp.ClientSession):
        """Fetches initial required data like pair address from DexScreener."""
        logger.info(f"[Bot {self.id}] Initializing: fetching pair data for {self.token_to_monitor}...")
        try:
            url = DEXSCREENER_PAIR_API_URL.format(tokenAddress=self.token_to_monitor)
            
            # Use async HTTP request with timeout
            timeout = aiohttp.ClientTimeout(total=10)
            async with session.get(url, timeout=timeout) as response:
                response.raise_for_status()
                pairs = await response.json()

            if not pairs:
                logger.error(f"[Bot {self.id}] No pairs found on DexScreener for {self.token_to_monitor}.")
                return False

            most_liquid_pair = pairs[0]
            self.pair_address = most_liquid_pair['pairAddress'].lower()
            self.dexscreener_data = most_liquid_pair
            self.quote_token_address = most_liquid_pair['quoteToken']['address'].lower()
            
            if 'v3' in most_liquid_pair.get('labels', []): 
                self.pair_version = 'v3'
            else: 
                self.pair_version = 'v2'
            
            logger.info(f"[Bot {self.id}] Initialized successfully. Monitoring Pair: {self.pair_address} (Version: {self.pair_version})")
            await self._send_activation_message()
            return True
        except asyncio.TimeoutError:
            logger.error(f"[Bot {self.id}] Timeout while fetching DexScreener data")
            return False
        except Exception as e:
            logger.error(f"[Bot {self.id}] Failed to initialize: {e}", exc_info=True)
            return False
            
    async def process_swap_event(self, swap_data: dict, token_info_cache: dict):
        """Processes a swap event and sends an alert if it meets the criteria."""
        try:
            base_token_info = token_info_cache.get(self.token_to_monitor)
            quote_token_info = token_info_cache.get(self.quote_token_address)
            pair_info = token_info_cache.get(self.pair_address)

            if not all([base_token_info, quote_token_info, pair_info]):
                logger.warning(f"[Bot {self.id}] Missing token info cache for swap {swap_data['tx_hash']}, cannot process.")
                return
            
            pair_token0 = pair_info.get('token0')
            if not pair_token0:
                logger.warning(f"[Bot {self.id}] Pair info for {self.pair_address} is missing token0 address.")
                return

            is_buy, base_amount, quote_amount = None, 0, 0
            
            if self.pair_version == 'v2':
                amount0_in, amount1_in = swap_data['amount0_in'], swap_data['amount1_in']
                amount0_out, amount1_out = swap_data['amount0_out'], swap_data['amount1_out']

                if pair_token0 == self.token_to_monitor:
                    is_buy = amount1_in > 0
                    base_amount = amount0_out if is_buy else amount0_in
                    quote_amount = amount1_in if is_buy else amount1_out
                else:
                    is_buy = amount0_in > 0
                    base_amount = amount1_out if is_buy else amount1_in
                    quote_amount = amount0_in if is_buy else amount0_out
            
            elif self.pair_version == 'v3':
                amount0, amount1 = swap_data['amount0'], swap_data['amount1']

                if pair_token0 == self.token_to_monitor:
                    is_buy = amount0 < 0
                    base_amount = abs(amount0)
                    quote_amount = abs(amount1)
                else:
                    is_buy = amount1 < 0
                    base_amount = abs(amount1)
                    quote_amount = abs(amount0)

            else: 
                return

            # Convert from raw amount to decimal amount
            base_amount /= (10**base_token_info['decimals'])
            quote_amount /= (10**quote_token_info['decimals'])

            price_usd = swap_data.get('price_usd', 0)
            usd_value = base_amount * price_usd
            
            direction = "Buy" if is_buy else "Sell"
            threshold = self.min_buy_usd if is_buy else self.min_sell_usd
            
            logger.info(f"[Bot {self.id}][TX: {swap_data['tx_hash'][:10]}] Processed {direction}: Value=${usd_value:,.2f} vs Threshold=${threshold:,.2f}")

            if usd_value >= threshold:
                logger.info(f"[Bot {self.id}] THRESHOLD MET! Sending alert for {direction} of ${usd_value:,.2f}.")
                
                alert_data = {
                    "direction": direction, "usd_value": usd_value,
                    "base_amount": base_amount, "quote_amount": quote_amount,
                    "tx_hash": swap_data['tx_hash'], "price_usd": price_usd
                }
                await self._send_telegram_alert(alert_data)
                
        except Exception as e:
            logger.error(f"[Bot {self.id}] Error processing swap event: {e}", exc_info=True)

    async def _send_telegram_alert(self, alert_data: dict):
        try:
            direction = alert_data['direction']
            usd_value = alert_data['usd_value']
            emoji_count = min(5, int(math.log(usd_value, 2)) - int(math.log(self.min_buy_usd if direction == "Buy" else self.min_sell_usd, 2)) + 1)
            emoji = ("🟢" * emoji_count) if direction == "Buy" else ("🔴" * emoji_count)
            base_token = self.dexscreener_data['baseToken']
            quote_token = self.dexscreener_data['quoteToken']
            socials = self.dexscreener_data.get('info', {}).get('socials', [])
            website = next((s['url'] for s in self.dexscreener_data.get('info', {}).get('websites', [])), None)
            twitter = next((s['url'] for s in socials if s['type'] == 'twitter'), None)
            telegram = next((s['url'] for s in socials if s['type'] == 'telegram'), None)
            links = [f"🔗 [Tx](https://abscan.org/tx/0x{alert_data['tx_hash']})", f"📈 [Chart](https://dexscreener.com/abstract/{self.pair_address})"]
            if website: links.append(f"[Website]({website})")
            if twitter: links.append(f"[Twitter]({twitter})")
            if telegram: links.append(f"[Telegram]({telegram})")
            links_line = " | ".join(links)
            message = (
                f"{emoji}\n"
                f"*{base_token['symbol']} {'Buy!' if direction == 'Buy' else 'Sell!'}*\n\n"
                f"💵 *Value:* `${usd_value:,.2f}`\n"
                f"🪙 `{alert_data['base_amount']:,.4f} {base_token['symbol']}` for `{alert_data['quote_amount']:,.4f} {quote_token['symbol']}`\n\n"
                f"💰 *Price:* `${alert_data['price_usd']:.6f}`\n"
                f"📊 *24h Volume:* `${self.dexscreener_data['volume']['h24']:,.2f}`\n"
                f"💧 *Liquidity:* `${self.dexscreener_data['liquidity']['usd']:,.2f}`\n\n"
                f"{links_line}"
            )
            
            # Add timeout for Telegram API calls
            await asyncio.wait_for(
                self.bot.send_message(
                    chat_id=self.chat_id, text=message, parse_mode='Markdown', disable_web_page_preview=True
                ),
                timeout=10.0
            )
        except asyncio.TimeoutError:
            logger.error(f"[Bot {self.id}] Timeout sending Telegram alert to chat {self.chat_id}")
        except Exception as e: 
            logger.error(f"[Bot {self.id}] Failed to send Telegram alert to chat {self.chat_id}: {e}")

    async def _send_activation_message(self):
        message = (
            f"✅ *Buy Bot Activated*\n\n"
            f"I am now monitoring `{self.dexscreener_data['baseToken']['symbol']}` for significant swaps.\n\n"
            f"Pair: `{self.pair_address}`\n"
            f"Buy Alert Threshold: `${self.min_buy_usd:,.2f}`\n"
            f"Sell Alert Threshold: `${self.min_sell_usd:,.2f}`"
        )
        try:
            await asyncio.wait_for(
                self.bot.send_message(chat_id=self.chat_id, text=message, parse_mode='Markdown'),
                timeout=10.0
            )
        except asyncio.TimeoutError:
            logger.error(f"[Bot {self.id}] Timeout sending activation message")
        except Exception as e: 
            logger.error(f"[Bot {self.id}] Failed to send activation message: {e}")


class BotManager:
    def __init__(self, loop: asyncio.AbstractEventLoop):
        logger.info("Initializing Bot Manager...")
        self.supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)
        self.w3 = Web3(Web3.HTTPProvider(RPC_URL))
        self.loop = loop
        self.managed_bots = {}
        self.pair_to_bots_map = defaultdict(list)
        self.processed_txs = self._load_cache(PROCESSED_TXS_CACHE_FILE, set)
        self.last_polled_block = self._load_cache(LAST_POLLED_BLOCK_FILE, int)
        self.token_info_cache = {}
        self.price_cache = {}
        
        # Use async lock instead of threading lock
        self.state_lock = asyncio.Lock()
        
        # Create aiohttp session
        self.http_session = None
        
        # Thread pool for blocking Web3 operations
        self.executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
        
        if not self.last_polled_block:
            self.last_polled_block = self.w3.eth.block_number
            logger.info(f"First run. Setting last polled block to {self.last_polled_block}.")

    async def __aenter__(self):
        """Async context manager entry"""
        self.http_session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit"""
        if self.http_session:
            await self.http_session.close()
        self.executor.shutdown(wait=True)

    def _load_cache(self, file_path, data_structure_factory):
        try:
            if os.path.exists(file_path):
                with open(file_path, 'r') as f: 
                    data = json.load(f)
                return data_structure_factory(data)
        except (IOError, json.JSONDecodeError): 
            pass
        return data_structure_factory()

    def _save_cache(self, file_path, data):
        try:
            with open(file_path, 'w') as f: 
                json.dump(list(data) if isinstance(data, set) else data, f)
        except IOError as e: 
            logger.error(f"Failed to save cache to {file_path}: {e}")

    async def fetch_initial_state(self):
        logger.info("Fetching initial bot configurations from Supabase...")
        try:
            # Run blocking Supabase operation in executor
            res = await self.loop.run_in_executor(
                self.executor,
                lambda: self.supabase.table("tg_bot_configs").select("*").eq("is_active", True).execute()
            )
            
            if res.data:
                for bot_config in res.data:
                    await self._add_or_update_bot(bot_config)
                logger.info(f"Initial state loaded. Managing {len(self.managed_bots)} bots.")
        except Exception as e: 
            logger.critical(f"Could not fetch initial state: {e}", exc_info=True)

    async def subscribe_to_db_changes(self):
        logger.warning("Using robust polling for DB updates.")
        asyncio.create_task(self._poll_db_for_updates())

    async def _poll_db_for_updates(self):
        while True:
            try:
                # Run blocking Supabase operation in executor
                res = await self.loop.run_in_executor(
                    self.executor,
                    lambda: self.supabase.table("tg_bot_configs").select("*").eq("needs_update", True).execute()
                )
                
                if res.data:
                    logger.info(f"Found {len(res.data)} bots to update.")
                    for bot_config in res.data:
                        await self._add_or_update_bot(bot_config)
                        # Update needs_update flag in executor
                        await self.loop.run_in_executor(
                            self.executor,
                            lambda: self.supabase.table("tg_bot_configs").update({"needs_update": False}).eq("id", bot_config['id']).execute()
                        )
            except Exception as e: 
                logger.error(f"Error in DB polling loop: {e}", exc_info=True)
            await asyncio.sleep(DB_POLL_INTERVAL_SECONDS)

    async def _add_or_update_bot(self, bot_config: dict):
        bot_id = UUID(bot_config['id'])
        is_active = bot_config.get('is_active', False)

        # --- Activation / Update Path ---
        if is_active:
            logger.info(f"Processing activation/update for bot {bot_id}...")
            # 1. Create the new bot instance first.
            new_bot = ManagedBuyBot(
                db_id=bot_id, token=bot_config['telegram_bot_token'],
                chat_id=bot_config['telegram_chat_id'], config=bot_config['config'], loop=self.loop
            )
            
            # 2. Perform network I/O (initialization) *before* acquiring the lock.
            # This is crucial to prevent holding the lock during long operations.
            initialized_successfully = await new_bot.initialize(self.http_session)
            
            if not initialized_successfully:
                logger.error(f"Failed to initialize bot {bot_id}. It will be deactivated if it was active.")
                # Fall through to deactivation logic below.
            else:
                # 3. Now that the bot is ready, acquire the lock for a very short time
                #    to update the shared state.
                async with self.state_lock:
                    # Remove any old instance of this bot that might exist.
                    if bot_id in self.managed_bots:
                        old_bot = self.managed_bots.pop(bot_id)
                        if old_bot.pair_address and old_bot.pair_address in self.pair_to_bots_map:
                            if bot_id in self.pair_to_bots_map[old_bot.pair_address]:
                                self.pair_to_bots_map[old_bot.pair_address].remove(bot_id)
                            if not self.pair_to_bots_map[old_bot.pair_address]:
                                del self.pair_to_bots_map[old_bot.pair_address]
                    
                    # Add the new, initialized bot to the managed state.
                    self.managed_bots[bot_id] = new_bot
                    self.pair_to_bots_map[new_bot.pair_address].append(bot_id)
                    logger.info(f"Bot {bot_id} is now active and managed.")
                return # Activation successful, we are done.

        # --- Deactivation Path ---
        # This code runs if is_active is False, or if initialization failed above.
        async with self.state_lock:
            if bot_id in self.managed_bots:
                logger.info(f"Deactivating bot {bot_id}...")
                bot_to_remove = self.managed_bots.pop(bot_id)
                if bot_to_remove.pair_address and bot_to_remove.pair_address in self.pair_to_bots_map:
                    if bot_id in self.pair_to_bots_map[bot_to_remove.pair_address]:
                        self.pair_to_bots_map[bot_to_remove.pair_address].remove(bot_id)
                    if not self.pair_to_bots_map[bot_to_remove.pair_address]:
                        del self.pair_to_bots_map[bot_to_remove.pair_address]
                logger.info(f"Bot {bot_id} deactivated.")

    async def poll_blockchain_for_swaps(self):
        """Main blockchain polling loop - now async"""
        while True:
            try:
                self.price_cache = {}
                
                async with self.state_lock:
                    monitored_pairs = list(self.pair_to_bots_map.keys())
                
                if not monitored_pairs:
                    await asyncio.sleep(POLLING_INTERVAL_SECONDS)
                    continue

                # Run blocking Web3 operation in executor
                latest_block = await self.loop.run_in_executor(
                    self.executor,
                    lambda: self.w3.eth.block_number
                )
                
                from_block = (self.last_polled_block + 1) if self.last_polled_block else latest_block - 1
                
                if from_block > latest_block:
                    await asyncio.sleep(POLLING_INTERVAL_SECONDS)
                    continue
                
                logger.info(f"Polling blocks {from_block} to {latest_block} for {len(monitored_pairs)} pairs: {monitored_pairs}")

                # Fetch logs in executor
                all_logs = await self._fetch_logs_in_parallel_async(from_block, latest_block, monitored_pairs)
                
                if all_logs:
                    logger.info(f"Found {len(all_logs)} total swap events. Processing...")
                    await self._process_and_distribute_logs_async(all_logs)
                else:
                    logger.info("No swap events found in this block range.")

                self.last_polled_block = latest_block
                
                # Save cache in executor to avoid blocking
                await self.loop.run_in_executor(
                    self.executor,
                    lambda: (
                        self._save_cache(LAST_POLLED_BLOCK_FILE, self.last_polled_block),
                        self._save_cache(PROCESSED_TXS_CACHE_FILE, self.processed_txs)
                    )
                )

            except Exception as e: 
                logger.error(f"Error in blockchain polling loop: {e}", exc_info=True)
            
            await asyncio.sleep(POLLING_INTERVAL_SECONDS)

    async def _fetch_logs_in_parallel_async(self, from_block, to_block, pair_addresses):
        """Async version of log fetching"""
        def fetch_chunk(chunk_filter):
            return self.w3.eth.get_logs(chunk_filter)
        
        all_logs = []
        topics = [[UNISWAP_V2_SWAP_TOPIC, UNISWAP_V3_SWAP_TOPIC]]
        
        tasks = []
        for i in range(from_block, to_block + 1, PARALLEL_FETCH_CHUNK_SIZE):
            chunk_filter = {
                "fromBlock": i, 
                "toBlock": min(i + PARALLEL_FETCH_CHUNK_SIZE - 1, to_block),
                "address": [Web3.to_checksum_address(addr) for addr in pair_addresses], 
                "topics": topics
            }
            task = self.loop.run_in_executor(self.executor, fetch_chunk, chunk_filter)
            tasks.append(task)
        
        # Wait for all tasks with timeout
        try:
            results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=30.0)
            for result in results:
                if isinstance(result, Exception):
                    logger.error(f"Error fetching log chunk: {result}")
                else:
                    all_logs.extend(result)
        except asyncio.TimeoutError:
            logger.error("Timeout while fetching logs")
        
        return all_logs

    async def _get_token_info_async(self, token_address: str, is_pair: bool = False) -> dict:
        """Async version of get_token_info that calls the robust sync version."""
        token_address = token_address.lower()
        if token_address in self.token_info_cache:
            # Avoid logging spam for cached items
            # logger.info(f"Token info for {token_address} found in cache")
            return self.token_info_cache[token_address]
        
        logger.info(f"Fetching token info for {token_address} (is_pair: {is_pair})")
        
        try:
            # Run the synchronous, robust logic in the executor
            info = await asyncio.wait_for(
                self.loop.run_in_executor(self.executor, self._get_token_info_sync, token_address, is_pair),
                timeout=15.0
            )
            logger.info(f"Successfully got token info for {token_address}")
            # The sync function already caches, so we just return
            return info
        except asyncio.TimeoutError:
            logger.error(f"Timeout getting token info for {token_address}")
            # Return a default failure dictionary
            info = {"symbol": "UNKNOWN", "decimals": 18}
            if is_pair:
                info.update({"token0": None, "token1": None})
            self.token_info_cache[token_address] = info
            return info

    async def _get_weth_price_in_usd_async(self) -> float:
        if 'weth_usd_price' in self.price_cache: 
            return self.price_cache['weth_usd_price']
        price = await self._get_price_from_pair_async(WETH_ADDRESS, USDC_ADDRESS, WETH_USDC_PAIR_ADDRESS, 'v2')
        self.price_cache['weth_usd_price'] = price
        return price

    async def _get_price_from_pair_async(self, base_addr: str, quote_addr: str, pair_addr: str, pair_version: str) -> float:
        """Async version of get_price_from_pair with better debugging"""
        logger.info(f"Getting price for {base_addr} vs {quote_addr} from pair {pair_addr} (version: {pair_version})")
        
        def get_price():
            try:
                base_addr_lower, quote_addr_lower = base_addr.lower(), quote_addr.lower()
                pair_contract_addr = Web3.to_checksum_address(pair_addr)
                
                logger.info(f"Getting token info for price calculation...")
                # These calls are still synchronous but run in executor
                base_info = self._get_token_info_sync(base_addr_lower)
                quote_info = self._get_token_info_sync(quote_addr_lower)
                pair_info = self._get_token_info_sync(pair_addr.lower(), is_pair=True)
                
                logger.info(f"Base: {base_info}, Quote: {quote_info}, Pair: {pair_info}")
                
                token0 = pair_info['token0']
                if not token0:
                    logger.error(f"No token0 found for pair {pair_addr}")
                    return 0.0
                
                if pair_version == 'v2':
                    logger.info("Processing V2 pair...")
                    pair_contract = self.w3.eth.contract(address=pair_contract_addr, abi=UNISWAP_V2_PAIR_ABI)
                    reserves = pair_contract.functions.getReserves().call()
                    reserve0, reserve1 = reserves[0], reserves[1]
                    
                    logger.info(f"V2 reserves: {reserve0}, {reserve1}")
                    
                    if token0 == base_addr_lower:
                        reserve_base = reserve0 / (10**base_info['decimals'])
                        reserve_quote = reserve1 / (10**quote_info['decimals'])
                    else:
                        reserve_base = reserve1 / (10**base_info['decimals'])
                        reserve_quote = reserve0 / (10**quote_info['decimals'])
                    
                    price = (reserve_quote / reserve_base) if reserve_base > 0 else 0.0
                    logger.info(f"V2 calculated price: {price}")
                    return price
                
                elif pair_version == 'v3':
                    logger.info("Processing V3 pair...")
                    pair_contract = self.w3.eth.contract(address=pair_contract_addr, abi=UNISWAP_V3_PAIR_ABI)
                    slot0 = pair_contract.functions.slot0().call()
                    sqrt_price_x96 = slot0[0]
                    
                    logger.info(f"V3 sqrtPriceX96: {sqrt_price_x96}")
                    
                    price_unadjusted = (sqrt_price_x96 / 2**96)**2
                    
                    if token0 == base_addr_lower:
                        price = price_unadjusted * (10**base_info['decimals']) / (10**quote_info['decimals'])
                    else:
                        price = (1 / price_unadjusted) * (10**quote_info['decimals']) / (10**base_info['decimals'])
                    
                    logger.info(f"V3 calculated price: {price}")
                    return price
                
                logger.warning(f"Unknown pair version: {pair_version}")
                return 0.0
            except Exception as e:
                logger.error(f"Failed to get price from pair {pair_addr}: {e}", exc_info=True)
                return 0.0
        
        try:
            price = await asyncio.wait_for(
                self.loop.run_in_executor(self.executor, get_price),
                timeout=20.0
            )
            logger.info(f"Successfully got price: {price}")
            return price
        except asyncio.TimeoutError:
            logger.error(f"Timeout getting price from pair {pair_addr}")
            return 0.0

    def _get_token_info_sync(self, token_address: str, is_pair: bool = False) -> dict:
        """Synchronous version for use in executor. Handles V2 and V3 pairs."""
        token_address = token_address.lower()
        if token_address in self.token_info_cache:
            return self.token_info_cache[token_address]

        info = {}
        try:
            checksum_address = Web3.to_checksum_address(token_address)
            if is_pair:
                # For pairs (both V2 and V3), we only need token0 and token1.
                # This avoids calling symbol() or decimals() which don't exist on V3 pairs.
                contract = self.w3.eth.contract(address=checksum_address, abi=MINIMAL_PAIR_ABI)
                info = {
                    "token0": contract.functions.token0().call().lower(),
                    "token1": contract.functions.token1().call().lower(),
                    "symbol": "PAIR",  # Dummy value, not used in calculations
                    "decimals": 18   # Dummy value, not used in calculations
                }
            else:
                # For standard ERC20 tokens
                contract = self.w3.eth.contract(address=checksum_address, abi=MINIMAL_ERC20_ABI)
                info = {
                    "symbol": contract.functions.symbol().call(),
                    "decimals": contract.functions.decimals().call()
                }
            
            self.token_info_cache[token_address] = info
            return info
        except Exception as e:
            logger.warning(f"Could not get token info for {token_address} (is_pair={is_pair}): {e}")
            # Return a default failure dictionary
            info = {"symbol": "UNKNOWN", "decimals": 18}
            if is_pair:
                info.update({"token0": None, "token1": None})
            self.token_info_cache[token_address] = info
            return info

    async def _process_and_distribute_logs_async(self, logs):
        """Async version of log processing with comprehensive debugging"""
        logs.sort(key=lambda x: (x['blockNumber'], x['logIndex']))
        
        logger.info("Getting WETH USD price...")
        try:
            weth_usd_price = await asyncio.wait_for(self._get_weth_price_in_usd_async(), timeout=15.0)
            logger.info(f"WETH USD price: ${weth_usd_price}")
        except asyncio.TimeoutError:
            logger.error("Timeout getting WETH price. Skipping this batch.")
            return
        except Exception as e:
            logger.error(f"Error getting WETH price: {e}")
            return
            
        if weth_usd_price == 0:
            logger.error("WETH price is 0. Skipping processing this batch.")
            return

        for i, log in enumerate(logs):
            try:
                tx_hash = log['transactionHash'].hex()
                logger.info(f"Processing log {i+1}/{len(logs)} for tx {tx_hash[:10]}")
                
                if tx_hash in self.processed_txs: 
                    logger.info(f"Tx {tx_hash[:10]} already processed, skipping")
                    continue
                
                pair_address = log['address'].lower()
                topic0 = log['topics'][0].hex()
                
                logger.info(f"Processing log for pair {pair_address} in tx {tx_hash[:10]}")

                # Parse swap data with timeout
                parsed_data = None
                try:
                    if topic0 == UNISWAP_V2_SWAP_TOPIC:
                        amounts = abi_decode(['uint256', 'uint256', 'uint256', 'uint256'], log['data'])
                        parsed_data = {
                            'type': 'v2', 
                            'amount0_in': amounts[0], 
                            'amount1_in': amounts[1], 
                            'amount0_out': amounts[2], 
                            'amount1_out': amounts[3]
                        }
                        logger.info(f"Decoded V2 swap data for {tx_hash[:10]}")
                    elif topic0 == UNISWAP_V3_SWAP_TOPIC:
                        amounts = abi_decode(['int256', 'int256'], log['data'][:64])
                        parsed_data = {
                            'type': 'v3', 
                            'amount0': amounts[0], 
                            'amount1': amounts[1]
                        }
                        logger.info(f"Decoded V3 swap data for {tx_hash[:10]}")
                    else:
                        logger.warning(f"Unknown topic {topic0} for tx {tx_hash[:10]}")
                        continue
                except Exception as e:
                    logger.error(f"Error decoding swap data for tx {tx_hash[:10]}: {e}")
                    continue
                
                if not parsed_data: 
                    logger.warning(f"No parsed data for tx {tx_hash[:10]}")
                    continue
                
                parsed_data['tx_hash'] = tx_hash
                
                # Get bots for this pair
                logger.info(f"Getting bots for pair {pair_address}")
                bot_ids_for_pair = []
                try:
                    # --- START OF FIX ---
                    # Acquire the lock with a timeout
                    await asyncio.wait_for(self.state_lock.acquire(), timeout=5.0)
                    try:
                        # Safely access the shared state now that lock is acquired
                        bot_ids_for_pair = self.pair_to_bots_map.get(pair_address, []).copy()
                        logger.info(f"Found {len(bot_ids_for_pair)} bots for pair {pair_address}")
                    finally:
                        # Always release the lock in a finally block
                        self.state_lock.release()
                except asyncio.TimeoutError:
                    logger.error(f"Timeout acquiring lock for tx {tx_hash[:10]}. Skipping this transaction.")
                    continue
                # --- END OF FIX ---
                
                if not bot_ids_for_pair: 
                    logger.info(f"No bots monitoring pair {pair_address}, skipping")
                    continue

                # Get first bot to determine token info needs
                first_bot = self.managed_bots.get(bot_ids_for_pair[0])
                if not first_bot: 
                    logger.warning(f"First bot {bot_ids_for_pair[0]} not found")
                    continue

                logger.info(f"First bot found: {first_bot.id}, token: {first_bot.token_to_monitor}")

                # Fetch token info with individual timeouts and error handling
                logger.info("Fetching token info...")
                try:
                    base_token_task = asyncio.wait_for(
                        self._get_token_info_async(first_bot.token_to_monitor, is_pair=False), 
                        timeout=10.0
                    )
                    quote_token_task = asyncio.wait_for(
                        self._get_token_info_async(first_bot.quote_token_address, is_pair=False),
                        timeout=10.0
                    )
                    pair_token_task = asyncio.wait_for(
                        self._get_token_info_async(pair_address, is_pair=True),
                        timeout=10.0
                    )
                    
                    await asyncio.gather(base_token_task, quote_token_task, pair_token_task)
                    logger.info("Token info fetched successfully")
                    
                except asyncio.TimeoutError:
                    logger.error(f"Timeout fetching token info for tx {tx_hash[:10]}")
                    continue
                except Exception as e:
                    logger.error(f"Error fetching token info for tx {tx_hash[:10]}: {e}")
                    continue

                # Calculate token price with timeout
                logger.info("Calculating token price...")
                token_price_usd = 0
                try:
                    if first_bot.quote_token_address == WETH_ADDRESS:
                        logger.info("Getting price against WETH")
                        price_in_weth = await asyncio.wait_for(
                            self._get_price_from_pair_async(
                                first_bot.token_to_monitor, WETH_ADDRESS, pair_address, first_bot.pair_version
                            ),
                            timeout=15.0
                        )
                        token_price_usd = price_in_weth * weth_usd_price
                        logger.info(f"Price in WETH: {price_in_weth}, USD: ${token_price_usd}")
                    elif first_bot.quote_token_address == USDC_ADDRESS:
                        logger.info("Getting price against USDC")
                        token_price_usd = await asyncio.wait_for(
                            self._get_price_from_pair_async(
                                first_bot.token_to_monitor, USDC_ADDRESS, pair_address, first_bot.pair_version
                            ),
                            timeout=15.0
                        )
                        logger.info(f"Price in USD: ${token_price_usd}")
                    else:
                        logger.warning(f"Pair {pair_address} is not against WETH or USDC. Cannot price accurately.")
                except asyncio.TimeoutError:
                    logger.error(f"Timeout calculating price for tx {tx_hash[:10]}")
                    continue
                except Exception as e:
                    logger.error(f"Error calculating price for tx {tx_hash[:10]}: {e}")
                    continue

                parsed_data['price_usd'] = token_price_usd

                # Process for all bots monitoring this pair
                logger.info(f"Processing swap for {len(bot_ids_for_pair)} bots...")
                tasks = []
                for bot_id in bot_ids_for_pair:
                    bot_instance = self.managed_bots.get(bot_id)
                    if bot_instance and bot_instance.pair_version == parsed_data['type']:
                        task = bot_instance.process_swap_event(parsed_data, self.token_info_cache)
                        tasks.append(task)
                    else:
                        logger.warning(f"Bot {bot_id} not found or version mismatch")
                
                # Run all bot processing concurrently with timeout
                if tasks:
                    try:
                        results = await asyncio.wait_for(
                            asyncio.gather(*tasks, return_exceptions=True), 
                            timeout=30.0
                        )
                        for j, result in enumerate(results):
                            if isinstance(result, Exception):
                                logger.error(f"Error in bot task {j}: {result}")
                        logger.info(f"Completed processing for {len(tasks)} bots")
                    except asyncio.TimeoutError:
                        logger.error(f"Timeout processing swap event {tx_hash}")
                else:
                    logger.info("No matching bots to process")

                self.processed_txs.add(tx_hash)
                logger.info(f"Successfully processed tx {tx_hash[:10]}")
                
            except Exception as e:
                logger.error(f"Critical error processing log {i+1}: {e}", exc_info=True)
                continue
        
        logger.info(f"Completed processing all {len(logs)} logs")


async def main():
    """Main entry point with proper async context management"""
    loop = asyncio.get_running_loop()
    
    async with BotManager(loop=loop) as manager:
        await manager.fetch_initial_state()
        await manager.subscribe_to_db_changes()
        
        logger.info("Bot Manager is running. Press Ctrl+C to stop.")
        
        # Run the blockchain polling loop
        try:
            await manager.poll_blockchain_for_swaps()
        except KeyboardInterrupt:
            logger.info("Received interrupt signal, shutting down...")
        except Exception as e:
            logger.critical(f"Critical error in main loop: {e}", exc_info=True)
        finally:
            logger.info("Manager shutting down...")


if __name__ == "__main__":
    try: 
        asyncio.run(main())
    except KeyboardInterrupt: 
        logger.info("Manager interrupted by user")