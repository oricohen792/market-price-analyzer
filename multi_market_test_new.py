import asyncio
import time
import os
from exchange import BinanceExchange, OKXExchange
from measurement import SignalMeasurement

class MultiMarketTester:
    def __init__(self, symbols: list):
        self.symbols = symbols
        self.measurements = {}  # Dictionary of measurement objects
        
    async def start(self):
        """Start all market clients with measurements"""
        # Create exchanges and measurements for both spot and futures
        tasks = []
        
        for symbol in self.symbols:
            # Binance Spot market
            binance_spot_exchange = BinanceExchange(symbol, futures=False)
            binance_spot_measurement = SignalMeasurement(binance_spot_exchange)
            binance_spot_key = f"{symbol}_BINANCE_SPOT"
            self.measurements[binance_spot_key] = binance_spot_measurement
            tasks.append(asyncio.create_task(binance_spot_exchange.connect()))
            
            # Binance Futures market
            binance_futures_exchange = BinanceExchange(symbol, futures=True)
            binance_futures_measurement = SignalMeasurement(binance_futures_exchange)
            binance_futures_key = f"{symbol}_BINANCE_FUTURES"
            self.measurements[binance_futures_key] = binance_futures_measurement
            tasks.append(asyncio.create_task(binance_futures_exchange.connect()))
            
            # OKX Spot market
            okx_spot_exchange = OKXExchange(symbol, futures=False)
            okx_spot_measurement = SignalMeasurement(okx_spot_exchange)
            okx_spot_key = f"{symbol}_OKX_SPOT"
            self.measurements[okx_spot_key] = okx_spot_measurement
            tasks.append(asyncio.create_task(okx_spot_exchange.connect()))
            
            # OKX Futures market
            okx_futures_exchange = OKXExchange(symbol, futures=True)
            okx_futures_measurement = SignalMeasurement(okx_futures_exchange)
            okx_futures_key = f"{symbol}_OKX_FUTURES"
            self.measurements[okx_futures_key] = okx_futures_measurement
            tasks.append(asyncio.create_task(okx_futures_exchange.connect()))
        
        # Start display loop and centralized measurement loop
        display_task = asyncio.create_task(self._display_loop())
        measurement_task = asyncio.create_task(self._centralized_measurement_loop())
        tasks.append(display_task)
        tasks.append(measurement_task)
        
        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            print("\nShutting down...")
            for measurement in self.measurements.values():
                await measurement.cleanup()
                await measurement.exchange.close()
    
    async def _centralized_measurement_loop(self):
        """Centralized measurement every 5 seconds for all markets"""
        while True:
            try:
                await asyncio.sleep(5)  # Wait exactly 5 seconds
                await self._process_all_markets()
            except asyncio.CancelledError:
                break
    
    async def _process_all_markets(self):
        """Process all markets: 1) Generate signals, 2) Store prices, 3) Check results"""
        current_time = time.time()
        
        # Step 1: Generate signals for all markets
        for measurement in self.measurements.values():
            # Generate signal for this market
            measurement.generate_signal(current_time)
        
        # Step 2: Check results for signals after 3 loops (15 seconds)
        for measurement in self.measurements.values():
            # Get current price for this market (even if no signal was generated this round)
            best_bid = measurement.exchange.order_book.get_best_bid()
            best_ask = measurement.exchange.order_book.get_best_ask()
            if best_bid and best_ask:
                current_price = (float(best_bid[0]) + float(best_ask[0])) / 2
                # Check signals at 3 loop intervals (15 seconds)
                measurement.check_signal_results(current_price)

    async def _display_loop(self):
        """Display summaries every 5 seconds"""
        while True:
            await asyncio.sleep(5)
            self._display_summaries()
    
    def _display_summaries(self):
        """Display market summaries"""
        os.system('clear')
        
        # Colors
        GREEN = '\033[92m'
        RED = '\033[91m'
        YELLOW = '\033[93m'
        BLUE = '\033[94m'
        CYAN = '\033[96m'
        BOLD = '\033[1m'
        RESET = '\033[0m'
        
        current_time = time.strftime("%H:%M:%S")
        print(f"\n{BLUE}{BOLD}{'='*160}{RESET}")
        print(f"{BLUE}{BOLD}🚀 MULTI-EXCHANGE SIGNAL ANALYSIS (BINANCE + OKX | SPOT + FUTURES) - {current_time}{RESET}")
        print(f"{BLUE}{BOLD}{'='*160}{RESET}")
        
        # Volume Table
        # Check for stale order books first
        stale_markets = []
        for symbol in self.symbols:
            market_keys = [
                f"{symbol}_BINANCE_SPOT",
                f"{symbol}_BINANCE_FUTURES", 
                f"{symbol}_OKX_SPOT",
                f"{symbol}_OKX_FUTURES"
            ]
            for market_key in market_keys:
                if market_key in self.measurements:
                    if self.measurements[market_key].exchange.order_book.is_stale():
                        exchange_type = market_key.replace(symbol + "_", "").replace("BINANCE", "BIN").replace("FUTURES", "FUT")
                        short_name = f"{symbol.replace('USDT', '')}_{exchange_type}"
                        stale_markets.append(short_name)
        
        # Display stale warning if any
        if stale_markets:
            print(f"\n{RED}{BOLD}⚠️  STALE ORDER BOOKS: {', '.join(stale_markets)}{RESET}")
        
        print(f"\n{YELLOW}{BOLD}📊 CURRENT VOLUME (1 BIPS DEPTH){RESET}")
        print("─" * 160)
        print(f"{BOLD}{'Market':<25} {'Mid Price':<15} {'Bid Vol (Rows)':<22} {'Ask Vol (Rows)':<22} {'Imbalance':<15} {'Stale Loops':<10}{RESET}")
        print("─" * 160)
        
        for symbol in self.symbols:
            market_keys = [
                f"{symbol}_BINANCE_SPOT",
                f"{symbol}_BINANCE_FUTURES", 
                f"{symbol}_OKX_SPOT",
                f"{symbol}_OKX_FUTURES"
            ]
            
            for market_key in market_keys:
                if market_key in self.measurements:
                    volume_info = self.measurements[market_key].get_current_volume_info()
                    
                    if volume_info['has_data']:
                        bid_vol = volume_info['bid_volume']
                        ask_vol = volume_info['ask_volume']
                        imbalance = (bid_vol - ask_vol) / (bid_vol + ask_vol) * 100 if (bid_vol + ask_vol) > 0 else 0
                        imbalance_color = GREEN if imbalance > 0 else RED if imbalance < 0 else RESET
                        
                        # Shorten market names for better display
                        exchange_type = market_key.replace(symbol + "_", "").replace("BINANCE", "BIN").replace("FUTURES", "FUT")
                        short_name = f"{symbol.replace('USDT', '')}_{exchange_type}"
                        stale_loops = volume_info['stale_price_loops']
                        stale_color = RED if stale_loops > 2 else YELLOW if stale_loops > 0 else GREEN
                        bid_rows = volume_info['bid_rows']
                        ask_rows = volume_info['ask_rows']
                        print(f"{CYAN}{short_name:<25}{RESET} {volume_info['mid_price']:>15,.4f} {round(bid_vol):>15,.0f} ({bid_rows:>2}) {round(ask_vol):>15,.0f} ({ask_rows:>2}) {imbalance_color}{imbalance:>+12.1f}%{RESET} {stale_color}{stale_loops:>8}{RESET}")
                    else:
                        status = "CONNECTED" if volume_info['connected'] else "NO DATA"
                        exchange_type = market_key.replace(symbol + "_", "").replace("BINANCE", "BIN").replace("FUTURES", "FUT")
                        short_name = f"{symbol.replace('USDT', '')}_{exchange_type}"
                        stale_loops = volume_info['stale_price_loops']
                        stale_color = RED if stale_loops > 2 else YELLOW if stale_loops > 0 else GREEN
                        bid_rows = volume_info['bid_rows']
                        ask_rows = volume_info['ask_rows']
                        print(f"{CYAN}{short_name:<25}{RESET} {YELLOW}{status:<77}{RESET} ({bid_rows}) ({ask_rows}) {stale_color}{stale_loops:>8}{RESET}")
        
        # Display detailed bips information
        print("\n" + "─" * 160)
        print(f"{BOLD}{'Market':<25} {'Bull Count':<12} {'Bull Win%':<10} {'Bull Bips':<12} {'Bear Count':<12} {'Bear Win%':<10} {'Bear Bips':<12}{RESET}")
        print("─" * 160)
        
        for symbol in self.symbols:
            market_keys = [
                f"{symbol}_BINANCE_SPOT",
                f"{symbol}_BINANCE_FUTURES", 
                f"{symbol}_OKX_SPOT",
                f"{symbol}_OKX_FUTURES"
            ]
            
            for market_key in market_keys:
                if market_key in self.measurements:
                    stats = self.measurements[market_key].get_detailed_stats()
                    exchange_type = market_key.replace(symbol + "_", "").replace("BINANCE", "BIN").replace("FUTURES", "FUT")
                    short_name = f"{symbol.replace('USDT', '')}_{exchange_type}"
                    
                    # Show single row with both bullish and bearish data
                    bull_count = stats['bullish_count'] if stats['bullish_count'] > 0 else 0
                    bull_win = stats['bullish_win_ratio'] if stats['bullish_count'] > 0 else 0
                    bull_bips = stats['bullish_final_bips'] if stats['bullish_count'] > 0 else 0
                    
                    bear_count = stats['bearish_count'] if stats['bearish_count'] > 0 else 0
                    bear_win = stats['bearish_win_ratio'] if stats['bearish_count'] > 0 else 0
                    bear_bips = stats['bearish_final_bips'] if stats['bearish_count'] > 0 else 0
                    
                    # Color coding for win rates
                    bull_win_color = GREEN if bull_win >= 50 else RED if bull_count > 0 else RESET
                    bear_win_color = GREEN if bear_win >= 50 else RED if bear_count > 0 else RESET
                    
                    # Use appropriate precision for different assets
                    if "BTC" in stats['symbol']:
                        print(f"{CYAN}{short_name:<25}{RESET} {bull_count:<12} {bull_win_color}{bull_win:>8.1f}%{RESET} {bull_bips:>+10.6f} {bear_count:<12} {bear_win_color}{bear_win:>8.1f}%{RESET} {bear_bips:>+10.6f}")
                    else:
                        print(f"{CYAN}{short_name:<25}{RESET} {bull_count:<12} {bull_win_color}{bull_win:>8.1f}%{RESET} {bull_bips:>+10.4f} {bear_count:<12} {bear_win_color}{bear_win:>8.1f}%{RESET} {bear_bips:>+10.4f}")
        
        # Summary stats
        total_signals = sum(self.measurements[key].get_stats()['bullish_count'] + self.measurements[key].get_stats()['bearish_count'] for key in self.measurements.keys())
        total_tracking = sum(self.measurements[key].get_stats()['tracking_count'] for key in self.measurements.keys())
        total_waiting = sum(self.measurements[key].get_stats()['waiting_for_price_change'] for key in self.measurements.keys())
        active_connections = sum(1 for key in self.measurements.keys() if self.measurements[key].get_stats()['connected'])
        total_markets = len(self.symbols) * 4  # Binance + OKX, both spot and futures for each symbol
        
        print("─" * 160)
        print(f"{BOLD}TOTAL: {active_connections}/{total_markets} markets active | {total_signals} completed signals | {total_tracking} tracking | {total_waiting} waiting for price change{RESET}")
        
        

async def main():
    markets = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    tester = MultiMarketTester(markets)
    await tester.start()

if __name__ == "__main__":
    asyncio.run(main())