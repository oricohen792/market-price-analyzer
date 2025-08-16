import time
import asyncio
import logging
from typing import Dict

logger = logging.getLogger(__name__)

class SignalMeasurement:
    def __init__(self, exchange_client):
        self.exchange = exchange_client
        
        # Signal tracking
        self.active_signals = {}  # loop_count -> signal_data (changed from timestamp)
        self.bullish_outcomes = []
        self.bearish_outcomes = []
        self.loop_counter = 0  # Track measurement loops
        
        # Mid price change tracking
        self.last_mid_price = None
        self.stale_price_loops = 0
    
    async def cleanup(self):
        """Clean up resources"""
        # No timers to clean up in new system
        pass
    
    def generate_signal(self, current_time):
        """Generate signal for current market state"""
        
        best_bid = self.exchange.order_book.get_best_bid()
        best_ask = self.exchange.order_book.get_best_ask()
        
        if best_bid and best_ask:
            best_bid_price = float(best_bid[0])
            best_ask_price = float(best_ask[0])
            
            # Use only top 1 level (best bid/ask) for signal generation
            best_bid_vol = float(best_bid[1])
            best_ask_vol = float(best_ask[1])
            
            if best_bid_vol > 0 and best_ask_vol > 0:
                # Calculate volume-weighted imbalance at best prices
                total_bid_vol = best_bid_price * best_bid_vol
                total_ask_vol = best_ask_price * best_ask_vol
                
                imbalance = (total_bid_vol - total_ask_vol) / (total_bid_vol + total_ask_vol) * 100
                signal = "BULLISH" if imbalance > 0 else "BEARISH"
                current_mid_price = (best_bid_price + best_ask_price) / 2
                
                # Store signal for tracking (using loop counter instead of timestamp)
                signal_data = {
                    'signal': signal,
                    'imbalance_strength': abs(imbalance),
                    'start_price': current_mid_price,
                    'start_loop': self.loop_counter,
                    'waiting_for_price_change': False  # Will be set to True after cycle completes
                }
                self.active_signals[self.loop_counter] = signal_data
                
                # Signal stored in active_signals for tracking
                
                # Return signal data for centralized processing
                return {
                    'signal': signal,
                    'mid_price': current_mid_price,
                    'imbalance': imbalance
                }
        
        return None  # No signal generated
    
    def update_price_tracking(self, current_price):
        """Update mid price change tracking"""
        price_changed = False
        
        if self.last_mid_price is None:
            self.last_mid_price = current_price
            self.stale_price_loops = 0
            price_changed = False
        elif abs(current_price - self.last_mid_price) < 1e-8:  # Price hasn't changed (using small epsilon for float comparison)
            self.stale_price_loops += 1
            price_changed = False
        else:
            self.last_mid_price = current_price
            self.stale_price_loops = 0
            price_changed = True
            
        return price_changed

    def check_signal_results(self, current_price):
        """Check and complete signals after loops (different timing for BTC vs others)"""
        # Update price tracking
        price_changed = self.update_price_tracking(current_price)
        
        self.loop_counter += 1  # Increment loop counter each time we check
        completed_signals = []
        
        # Determine completion threshold based on asset
        completion_loops = 6  # All assets: 6 loops (30 seconds)
        
        for start_loop, signal_data in list(self.active_signals.items()):
            loops_elapsed = self.loop_counter - start_loop
            
            # Check if signal cycle is complete
            if loops_elapsed >= completion_loops:
                # Mark signal as waiting for price change if not already marked
                if not signal_data.get('waiting_for_price_change', False):
                    signal_data['waiting_for_price_change'] = True
                    signal_data['cycle_complete_price'] = current_price
                
                # Complete signal only if price has changed after cycle completion
                if signal_data.get('waiting_for_price_change', False) and price_changed:
                    self._complete_signal(signal_data, current_price)
                    completed_signals.append(start_loop)
        
        # Clean up completed signals
        for start_loop in completed_signals:
            self.active_signals.pop(start_loop, None)
    
    def _complete_signal(self, signal_data, current_price):
        """Complete a signal after loops and calculate outcome"""
        signal = signal_data['signal']
        imbalance_strength = signal_data['imbalance_strength']
        start_price = signal_data['start_price']
        
        # Calculate final price change
        final_change = ((current_price - start_price) / start_price) * 10000
        
        
        outcome = {
            'signal': signal,
            'imbalance_strength': imbalance_strength,
            'final_change': final_change,
            'correct': (signal == "BULLISH" and final_change > 0) or (signal == "BEARISH" and final_change < 0)
        }
        
        # Store outcome (keep all data since bot start)
        if signal == "BULLISH":
            self.bullish_outcomes.append(outcome)
        else:
            self.bearish_outcomes.append(outcome)
    
    
    def get_stats(self) -> Dict:
        """Get current measurement statistics"""
        market_info = self.exchange.get_market_info()
        
        # Count signals waiting for price change
        waiting_count = sum(1 for signal in self.active_signals.values() if signal.get('waiting_for_price_change', False))
        
        stats = {
            'symbol': market_info['display_name'],
            'connected': market_info['connected'],
            'bullish_count': len(self.bullish_outcomes),
            'bearish_count': len(self.bearish_outcomes),
            'tracking_count': len(self.active_signals),
            'waiting_for_price_change': waiting_count,
            'overall_accuracy': 0,
            'bullish_accuracy': 0,
            'bearish_accuracy': 0
        }
        
        total_correct = 0
        total_signals = 0
        
        if self.bullish_outcomes:
            bullish_correct = sum(1 for o in self.bullish_outcomes if o['correct'])
            stats['bullish_accuracy'] = (bullish_correct / len(self.bullish_outcomes)) * 100
            total_correct += bullish_correct
            total_signals += len(self.bullish_outcomes)
        
        if self.bearish_outcomes:
            bearish_correct = sum(1 for o in self.bearish_outcomes if o['correct'])
            stats['bearish_accuracy'] = (bearish_correct / len(self.bearish_outcomes)) * 100
            total_correct += bearish_correct
            total_signals += len(self.bearish_outcomes)
        
        if total_signals > 0:
            stats['overall_accuracy'] = (total_correct / total_signals) * 100
        
        return stats

    def get_detailed_stats(self) -> Dict:
        """Get detailed statistics including average bips change for each direction"""
        stats = self.get_stats()
        
        # Calculate final bips change, win ratio, and standard deviation for each direction
        if self.bullish_outcomes:
            bullish_final_change = sum(o['final_change'] for o in self.bullish_outcomes) / len(self.bullish_outcomes)
            bullish_correct = sum(1 for o in self.bullish_outcomes if o['correct'])
            
            # Calculate standard deviation for final bips
            if len(self.bullish_outcomes) > 1:
                variance = sum((o['final_change'] - bullish_final_change) ** 2 for o in self.bullish_outcomes) / len(self.bullish_outcomes)
                bullish_final_std = variance ** 0.5
            else:
                bullish_final_std = 0.0
            
            stats['bullish_final_bips'] = bullish_final_change
            stats['bullish_final_std'] = bullish_final_std
            stats['bullish_win_ratio'] = (bullish_correct / len(self.bullish_outcomes)) * 100
        else:
            stats['bullish_final_bips'] = 0
            stats['bullish_final_std'] = 0
            stats['bullish_win_ratio'] = 0
            
        if self.bearish_outcomes:
            bearish_final_change = sum(o['final_change'] for o in self.bearish_outcomes) / len(self.bearish_outcomes)
            bearish_correct = sum(1 for o in self.bearish_outcomes if o['correct'])
            
            # Calculate standard deviation for final bips
            if len(self.bearish_outcomes) > 1:
                variance = sum((o['final_change'] - bearish_final_change) ** 2 for o in self.bearish_outcomes) / len(self.bearish_outcomes)
                bearish_final_std = variance ** 0.5
            else:
                bearish_final_std = 0.0
            
            stats['bearish_final_bips'] = bearish_final_change
            stats['bearish_final_std'] = bearish_final_std
            stats['bearish_win_ratio'] = (bearish_correct / len(self.bearish_outcomes)) * 100
        else:
            stats['bearish_final_bips'] = 0
            stats['bearish_final_std'] = 0
            stats['bearish_win_ratio'] = 0
        
        return stats
    
    def get_current_volume_info(self) -> Dict:
        """Get current volume information for both sides (best bid/ask only)"""
        market_info = self.exchange.get_market_info()
        
        best_bid = self.exchange.order_book.get_best_bid()
        best_ask = self.exchange.order_book.get_best_ask()
        
        volume_info = {
            'symbol': market_info['display_name'],
            'connected': market_info['connected'],
            'bid_volume': 0.0,
            'ask_volume': 0.0,
            'mid_price': 0.0,
            'has_data': False,
            'stale_price_loops': self.stale_price_loops,
            'bid_rows': 0,
            'ask_rows': 0
        }
        
        if best_bid and best_ask:
            best_bid_price = float(best_bid[0])
            best_ask_price = float(best_ask[0])
            mid_price = (best_bid_price + best_ask_price) / 2
            
            # Calculate 1 bips depth (0.01% of mid price)
            one_bips = mid_price * 0.0001
            
            # Get order book depth for calculations
            depth = self.exchange.order_book.get_top_levels(100)  # Get up to 100 levels to find 1 bips
            bid_depth = depth['bids']
            ask_depth = depth['asks']
            
            # Calculate bid side volume within 1 bips
            total_bid_vol = 0.0
            bid_rows = 0
            if bid_depth:
                for price_str, quantity_str in bid_depth:
                    price = float(price_str)
                    quantity = float(quantity_str)
                    
                    # Check if this price is within 1 bips of best bid
                    if best_bid_price - price <= one_bips:
                        total_bid_vol += price * quantity
                        bid_rows += 1
                    else:
                        break
            
            # Calculate ask side volume within 1 bips
            total_ask_vol = 0.0
            ask_rows = 0
            if ask_depth:
                for price_str, quantity_str in ask_depth:
                    price = float(price_str)
                    quantity = float(quantity_str)
                    
                    # Check if this price is within 1 bips of best ask
                    if price - best_ask_price <= one_bips:
                        total_ask_vol += price * quantity
                        ask_rows += 1
                    else:
                        break
            
            volume_info.update({
                'bid_volume': total_bid_vol,
                'ask_volume': total_ask_vol,
                'mid_price': mid_price,
                'has_data': True,
                'bid_rows': bid_rows,
                'ask_rows': ask_rows
            })
        
        return volume_info