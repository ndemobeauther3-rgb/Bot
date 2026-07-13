import asyncio
import json
import websockets
import pandas as pd
import pandas_ta as ta
import csv
import os
import sys
from datetime import datetime
from collections import deque

# =====================================================================
#  CREDENTIALS (Pulled securely from system environment variables)
# =====================================================================
API_TOKEN = os.getenv(DERIV_API_TOKEN)
APP_ID = os.getenv(DERIV_APP_ID)

if not API_TOKEN or not APP_ID
    print([CRITICAL ERROR] Missing API credentials!)
    print(Please set DERIV_API_TOKEN and DERIV_APP_ID environment variables.)
    sys.exit(1)

SYMBOL = R_75                 # Volatility 75 Index
DIGIT_BARRIER = 4               # Target digits boundary
CONTRACT_TYPE = DIGITOVER     # DIGITOVER or DIGITUNDER
LOG_FILE = deriv_trade_history.csv

class HighEfficiencyBot
    def __init__(self)
        self.digit_history = deque(maxlen=100)
        self.consecutive_losses = 0
        self.starting_balance = 0.0
        self.current_balance = 0.0
        self.is_trade_active = False
        self.system_halted = False
        self.ema_20 = None
        self.ema_50 = None
        self.rsi_14 = None

    async def run(self)
        uri = fwssws.derivws.comwebsocketsv3app_id={APP_ID}
        async with websockets.connect(uri) as ws
            print([SYSTEM] Network Connection Initialized. Connecting to Deriv...)
            await ws.send(json.dumps({authorize API_TOKEN}))
            asyncio.create_task(self.keep_alive(ws))
            
            async for message in ws
                data = json.loads(message)
                await self.process_packet(data, ws)

    async def keep_alive(self, ws)
        while True
            await asyncio.sleep(15)
            if not self.system_halted
                try
                    await ws.send(json.dumps({ping 1}))
                except Exception
                    break

    async def process_packet(self, data, ws)
        msg_type = data.get(msg_type)
        
        if msg_type == authorize
            if error in data
                print(f[ERROR] Authorization failed {data['error']['message']})
                self.system_halted = True
                return
            self.current_balance = float(data[authorize][balance])
            if self.starting_balance == 0.0
                self.starting_balance = self.current_balance
            print(f[AUTH] Verified. Account Balance ${self.current_balance})
            
            await ws.send(json.dumps({ticks SYMBOL}))
            await ws.send(json.dumps({
                ticks_history SYMBOL, 
                end latest, 
                style candles, 
                granularity 60, 
                count 100,
                subscribe 1
            }))

        elif msg_type == candles
            self.process_candles(data.get(candles, []))

        elif msg_type == tick
            await self.process_tick(data.get(tick, {}), ws)
            
        elif msg_type == buy
            if error in data
                print(f[REJECTED] Trade entry blocked by broker {data['error']['message']})
                self.is_trade_active = False
                return
            contract_id = data['buy']['contract_id']
            print(f[EXECUTION] Order placed successfully. Contract ID {contract_id})
            await ws.send(json.dumps({proposal_open_contract 1, contract_id contract_id, subscribe 1}))
            
        elif msg_type == proposal_open_contract
            self.handle_contract_update(data.get(proposal_open_contract, {}))

    def process_candles(self, candles_data)
        if not candles_data return
        df = pd.DataFrame(candles_data)
        df['close'] = df['close'].astype(float)
        
        df['ema_20'] = ta.ema(df['close'], length=20)
        df['ema_50'] = ta.ema(df['close'], length=50)
        df['rsi_14'] = ta.rsi(df['close'], length=14)
        
        latest = df.iloc[-1]
        self.ema_20 = latest['ema_20']
        self.ema_50 = latest['ema_50']
        self.rsi_14 = latest['rsi_14']

    async def process_tick(self, tick, ws)
        if self.system_halted or self.is_trade_active
            return
            
        price = tick.get(quote)
        if not price return
        
        digit = int(str(price).split(.)[-1][-1])
        self.digit_history.append(digit)
        
        if len(self.digit_history)  100 or self.rsi_14 is None
            return
            
        if CONTRACT_TYPE == DIGITOVER
            winning_ticks_count = sum(1 for d in self.digit_history if d  DIGIT_BARRIER)
        else
            winning_ticks_count = sum(1 for d in self.digit_history if d  DIGIT_BARRIER)
            
        probability = (winning_ticks_count  100)  100
        
        trend_bullish = self.ema_20  self.ema_50
        momentum_strong = self.rsi_14  50
        high_probability = probability = 80.0
        
        conditions_met = sum([trend_bullish, momentum_strong, high_probability])
        
        if conditions_met = 3 and high_probability
            await self.execute_trade(ws)

    async def execute_trade(self, ws)
        self.is_trade_active = True
        stake = max(0.35, round(self.current_balance  0.01, 2)) 
        
        trade_proposal = {
            buy 1,
            price stake,
            parameters {
                amount stake,
                basis stake,
                contract_type CONTRACT_TYPE,
                currency USD,
                duration 1,  
                duration_unit t,
                symbol SYMBOL,
                barrier str(DIGIT_BARRIER)
            }
        }
        await ws.send(json.dumps(trade_proposal))

    def handle_contract_update(self, contract)
        if not contract.get(is_sold) 
            return  
            
        self.is_trade_active = False
        contract_id = contract.get(contract_id)
        profit = float(contract.get(profit, 0.0))
        stake = float(contract.get(buy_price, 0.0))
        self.current_balance = float(contract.get(balance_after, self.current_balance))
        
        outcome = WIN if profit  0 else LOSS
        
        if outcome == WIN
            print(f[WIN] Position closed in profit! +${profit.2f})
            self.consecutive_losses = 0
        else
            print(f[LOSS] Position closed out. ${profit.2f})
            self.consecutive_losses += 1
            
        self.log_trade_to_csv(contract_id, CONTRACT_TYPE, stake, profit, outcome)
        
        target_profit_reached = self.current_balance = (self.starting_balance  1.15) 
        max_daily_loss_reached = self.current_balance = (self.starting_balance  0.95) 
        
        if self.consecutive_losses = 3
            print([HALT] Circuit Breaker Activated 3 Consecutive Losses Encountered.)
            self.system_halted = True
        elif target_profit_reached
            print([HALT] Daily Target Achieved! Target ceiling cleared. Profits locked.)
            self.system_halted = True
        elif max_daily_loss_reached
            print([HALT] Risk Shield Activated 5% maximum acceptable risk allocation breached.)
            self.system_halted = True

    def log_trade_to_csv(self, contract_id, contract_type, stake, profit, outcome)
        timestamp = datetime.now().strftime(%Y-%m-%d %H%M%S)
        headers = [Timestamp, Contract ID, Type, Stake ($), ProfitLoss ($), Outcome, Account Balance ($)]
        try
            with open(LOG_FILE, mode=a, newline=) as file
                writer = csv.writer(file)
                if file.tell() == 0
                    writer.writerow(headers) 
                writer.writerow([timestamp, contract_id, contract_type, stake, profit, outcome, self.current_balance])
        except Exception as e
            print(f[ERROR] Transaction file logging write failure {e})

if __name__ == __main__
    bot = HighEfficiencyBot()
    try
        asyncio.run(bot.run())
    except KeyboardInterrupt
        print(n[SYSTEM] Shutdown manual instruction caught. Exiting securely.)