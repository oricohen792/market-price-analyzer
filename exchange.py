import asyncio
import websockets
import json
from typing import Dict, List, Optional
from decimal import Decimal
import logging
import time

logger = logging.getLogger(__name__)

class OrderBook:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.bids: Dict[str, str] = {}
        self.asks: Dict[str, str] = {}
        self.last_update_id: Optional[int] = None
        self.last_update_time: float = 0
        
    def update(self, bids: List[List[str]], asks: List[List[str]], update_id: int):
        self.last_update_id = update_id
        self.last_update_time = time.time()
        
        for price, quantity in bids:
            # Handle both "0.00000000" and "0.000" (futures format)
            if float(quantity) == 0.0:
                self.bids.pop(price, None)
            else:
                self.bids[price] = quantity
                
        for price, quantity in asks:
            # Handle both "0.00000000" and "0.000" (futures format)  
            if float(quantity) == 0.0:
                self.asks.pop(price, None)
            else:
                self.asks[price] = quantity
    
    def get_best_bid(self) -> Optional[tuple]:
        if not self.bids:
            return None
        best_price = max(self.bids.keys(), key=lambda x: Decimal(x))
        return (best_price, self.bids[best_price])
    
    def get_best_ask(self) -> Optional[tuple]:
        if not self.asks:
            return None
        best_price = min(self.asks.keys(), key=lambda x: Decimal(x))
        return (best_price, self.asks[best_price])
    
    def get_top_levels(self, levels: int = 10) -> Dict:
        sorted_bids = sorted(self.bids.items(), key=lambda x: Decimal(x[0]), reverse=True)[:levels]
        sorted_asks = sorted(self.asks.items(), key=lambda x: Decimal(x[0]))[:levels]
        return {
            'bids': sorted_bids,
            'asks': sorted_asks
        }
    
    def is_stale(self, max_age_seconds: float = 10.0) -> bool:
        """Check if order book hasn't been updated recently"""
        if self.last_update_time == 0:
            return True  # Never updated
        return (time.time() - self.last_update_time) > max_age_seconds
    

class BinanceExchange:
    def __init__(self, symbol: str, futures: bool = False):
        self.symbol = symbol.lower()
        self.futures = futures
        self.order_book = OrderBook(symbol)
        self.exchange_name = "BINANCE"
        
        # Use different WebSocket URLs for spot vs futures
        if futures:
            # Binance USD-M Futures WebSocket
            self.ws_url = f"wss://fstream.binance.com/ws/{self.symbol}@depth"
        else:
            self.ws_url = f"wss://stream.binance.com:9443/ws/{self.symbol}@depth"
        
        self.websocket = None
        self.last_message_time = 0
        self.heartbeat_interval = 30  # Send ping every 30 seconds
        self.connection_timeout = 60  # Reconnect if no message for 60 seconds
        self.reconnect_delay = 5  # Wait 5 seconds before reconnecting
        self.max_reconnect_attempts = 10
        self.reconnect_attempts = 0
        self.is_connected = False
        self.should_reconnect = True
        
    async def connect(self):
        try:
            market_type = "FUTURES" if self.futures else "SPOT"
            logger.info(f"Connecting to {self.symbol} {market_type} at {self.ws_url}")
            
            # Add connection timeout
            self.websocket = await asyncio.wait_for(
                websockets.connect(self.ws_url), 
                timeout=10.0
            )
            logger.info(f"Connected to {self.symbol} {market_type}")
            self.is_connected = True
            self.reconnect_attempts = 0
            self.last_message_time = time.time()
            
            # Start heartbeat and monitoring tasks
            heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            monitor_task = asyncio.create_task(self._connection_monitor())
            
            await self._listen()
        except asyncio.TimeoutError:
            market_type = "FUTURES" if self.futures else "SPOT"
            logger.error(f"Connection timeout for {self.symbol} {market_type}")
            await self._reconnect()
        except Exception as e:
            market_type = "FUTURES" if self.futures else "SPOT"
            logger.error(f"Connection failed for {self.symbol} {market_type}: {e}")
            await self._reconnect()
    
    async def _heartbeat_loop(self):
        """Send periodic pings to keep connection alive"""
        while self.is_connected and self.websocket:
            try:
                await asyncio.sleep(self.heartbeat_interval)
                if self.websocket and self.is_connected:
                    await self.websocket.ping()
                    logger.debug(f"Sent ping to {self.symbol}")
            except Exception as e:
                logger.warning(f"Heartbeat failed for {self.symbol}: {e}")
                break
    
    async def _connection_monitor(self):
        """Monitor connection health and trigger reconnection if needed"""
        while self.is_connected and self.websocket:
            try:
                await asyncio.sleep(10)  # Check every 10 seconds
                
                # Check connection health
                if not self.check_connection_health():
                    logger.warning(f"Connection unhealthy for {self.symbol}, triggering reconnection")
                    await self._reconnect()
                    break
                    
            except Exception as e:
                logger.warning(f"Connection monitor failed for {self.symbol}: {e}")
                break
    
    async def _reconnect(self):
        """Reconnect with exponential backoff"""
        if not self.should_reconnect or self.reconnect_attempts >= self.max_reconnect_attempts:
            logger.error(f"Max reconnection attempts reached for {self.symbol}")
            return
        
        self.is_connected = False
        if self.websocket:
            try:
                await self.websocket.close()
            except:
                pass
            self.websocket = None
        
        self.reconnect_attempts += 1
        delay = min(self.reconnect_delay * (2 ** (self.reconnect_attempts - 1)), 60)
        
        market_type = "FUTURES" if self.futures else "SPOT"
        logger.info(f"Reconnecting to {self.symbol} {market_type} in {delay}s (attempt {self.reconnect_attempts}/{self.max_reconnect_attempts})")
        
        await asyncio.sleep(delay)
        
        if self.should_reconnect:
            await self.connect()
    
    async def close(self):
        """Close the connection and stop reconnecting"""
        self.should_reconnect = False
        self.is_connected = False
        if self.websocket:
            try:
                await self.websocket.close()
            except:
                pass
            self.websocket = None
    
    async def _listen(self):
        """Listen for WebSocket messages"""
        try:
            async for message in self.websocket:
                self.last_message_time = time.time()  # Update last message time
                data = json.loads(message)
                await self._handle_message(data)
        except websockets.exceptions.ConnectionClosed:
            logger.warning(f"WebSocket connection closed for {self.symbol}")
            await self._reconnect()
        except Exception as e:
            logger.error(f"Error in {self.symbol}: {e}")
            await self._reconnect()
    
    async def _handle_message(self, data: dict):
        """Handle incoming WebSocket messages"""
        if 'e' in data and data['e'] == 'depthUpdate':
            bids = data['b']
            asks = data['a']
            update_id = data['u']
            
            self.order_book.update(bids, asks, update_id)
            
            # Order book updated successfully
    
    def get_connection_status(self) -> bool:
        return self.is_connected
    
    def check_connection_health(self) -> bool:
        """Check if connection is healthy (has recent messages)"""
        if not self.is_connected or not self.websocket:
            return False
        
        current_time = time.time()
        time_since_last_message = current_time - self.last_message_time
        
        # Connection is healthy if we received a message in the last 2 minutes
        return time_since_last_message < 120
    
    def get_market_info(self) -> Dict:
        """Get basic market information"""
        market_type = "FUTURES" if self.futures else "SPOT"
        return {
            'symbol': self.symbol.upper(),
            'market_type': market_type,
            'display_name': f"{self.symbol.upper()}-{self.exchange_name}-{market_type}",
            'connected': self.get_connection_status()
        }


class OKXExchange:
    def __init__(self, symbol: str, futures: bool = False):
        self.symbol = symbol.upper()  # OKX uses uppercase
        self.futures = futures
        self.order_book = OrderBook(symbol)
        self.exchange_name = "OKX"
        
        # Convert symbol format: BTCUSDT -> BTC-USDT for OKX
        if "USDT" in self.symbol:
            base = self.symbol.replace("USDT", "")
            okx_symbol = f"{base}-USDT"
        else:
            okx_symbol = self.symbol
            
        # Use different WebSocket URLs for spot vs futures
        if futures:
            # OKX Perpetual Futures WebSocket
            self.ws_url = f"wss://ws.okx.com:8443/ws/v5/public"
            self.subscribe_msg = {
                "op": "subscribe",
                "args": [{
                    "channel": "books5",
                    "instId": f"{okx_symbol}-SWAP"
                }]
            }
        else:
            # OKX Spot WebSocket
            self.ws_url = f"wss://ws.okx.com:8443/ws/v5/public"
            self.subscribe_msg = {
                "op": "subscribe", 
                "args": [{
                    "channel": "books5",
                    "instId": okx_symbol
                }]
            }
            
        self.websocket = None
        self.last_message_time = 0
        self.heartbeat_interval = 30
        self.connection_timeout = 60
        self.reconnect_delay = 5
        self.max_reconnect_attempts = 10
        self.reconnect_attempts = 0
        self.is_connected = False
        self.should_reconnect = True
        
    async def connect(self):
        try:
            market_type = "FUTURES" if self.futures else "SPOT"
            logger.info(f"Connecting to OKX {self.symbol} {market_type} at {self.ws_url}")
            
            self.websocket = await asyncio.wait_for(
                websockets.connect(self.ws_url), 
                timeout=10.0
            )
            
            # Send subscription message
            await self.websocket.send(json.dumps(self.subscribe_msg))
            logger.info(f"Connected to OKX {self.symbol} {market_type}")
            
            self.is_connected = True
            self.reconnect_attempts = 0
            self.last_message_time = time.time()
            
            # Start heartbeat and monitoring tasks  
            heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            monitor_task = asyncio.create_task(self._connection_monitor())
            
            await self._listen()
        except asyncio.TimeoutError:
            market_type = "FUTURES" if self.futures else "SPOT"
            logger.error(f"Connection timeout for OKX {self.symbol} {market_type}")
            await self._reconnect()
        except Exception as e:
            market_type = "FUTURES" if self.futures else "SPOT"
            logger.error(f"Connection failed for OKX {self.symbol} {market_type}: {e}")
            await self._reconnect()
    
    async def _heartbeat_loop(self):
        """Send periodic pings to keep connection alive"""
        while self.is_connected and self.websocket:
            try:
                await asyncio.sleep(self.heartbeat_interval)
                if self.websocket and self.is_connected:
                    await self.websocket.ping()
                    logger.debug(f"Sent ping to OKX {self.symbol}")
            except Exception as e:
                logger.warning(f"Heartbeat failed for OKX {self.symbol}: {e}")
                break
    
    async def _connection_monitor(self):
        """Monitor connection health and trigger reconnection if needed"""
        while self.is_connected and self.websocket:
            try:
                await asyncio.sleep(10)
                
                if not self.check_connection_health():
                    logger.warning(f"Connection unhealthy for OKX {self.symbol}, triggering reconnection")
                    await self._reconnect()
                    break
                    
            except Exception as e:
                logger.warning(f"Connection monitor failed for OKX {self.symbol}: {e}")
                break
    
    async def _reconnect(self):
        """Reconnect with exponential backoff"""
        if not self.should_reconnect or self.reconnect_attempts >= self.max_reconnect_attempts:
            logger.error(f"Max reconnection attempts reached for OKX {self.symbol}")
            return
        
        self.is_connected = False
        if self.websocket:
            try:
                await self.websocket.close()
            except:
                pass
            self.websocket = None
        
        self.reconnect_attempts += 1
        delay = min(self.reconnect_delay * (2 ** (self.reconnect_attempts - 1)), 60)
        
        market_type = "FUTURES" if self.futures else "SPOT"
        logger.info(f"Reconnecting to OKX {self.symbol} {market_type} in {delay}s (attempt {self.reconnect_attempts}/{self.max_reconnect_attempts})")
        
        await asyncio.sleep(delay)
        
        if self.should_reconnect:
            await self.connect()
    
    async def close(self):
        """Close the connection and stop reconnecting"""
        self.should_reconnect = False
        self.is_connected = False
        if self.websocket:
            try:
                await self.websocket.close()
            except:
                pass
            self.websocket = None
    
    async def _listen(self):
        """Listen for WebSocket messages"""
        try:
            async for message in self.websocket:
                self.last_message_time = time.time()
                data = json.loads(message)
                await self._handle_message(data)
        except websockets.exceptions.ConnectionClosed:
            logger.warning(f"WebSocket connection closed for OKX {self.symbol}")
            await self._reconnect()
        except Exception as e:
            logger.error(f"Error in OKX {self.symbol}: {e}")
            await self._reconnect()
    
    async def _handle_message(self, data: dict):
        """Handle incoming WebSocket messages"""
        if 'data' in data:
            for item in data['data']:
                if 'bids' in item and 'asks' in item:
                    bids = item['bids']
                    asks = item['asks']
                    
                    # Convert OKX format to Binance format for compatibility
                    formatted_bids = [[bid[0], bid[1]] for bid in bids]
                    formatted_asks = [[ask[0], ask[1]] for ask in asks]
                    
                    # Use timestamp as update_id
                    update_id = int(item.get('ts', time.time() * 1000))
                    
                    self.order_book.update(formatted_bids, formatted_asks, update_id)
                    # Order book updated successfully
    
    def get_connection_status(self) -> bool:
        return self.is_connected
    
    def check_connection_health(self) -> bool:
        """Check if connection is healthy (has recent messages)"""
        if not self.is_connected or not self.websocket:
            return False
        
        current_time = time.time()
        time_since_last_message = current_time - self.last_message_time
        
        return time_since_last_message < 120
    
    def get_market_info(self) -> Dict:
        """Get basic market information"""
        market_type = "FUTURES" if self.futures else "SPOT"
        return {
            'symbol': self.symbol,
            'market_type': market_type,
            'display_name': f"{self.symbol}-{self.exchange_name}-{market_type}",
            'connected': self.get_connection_status()
        }