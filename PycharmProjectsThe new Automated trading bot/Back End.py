import logging
import random
import threading
import time
import os
import pandas as pd
import mysql.connector
from datetime import datetime, timedelta
from flask import Flask, request, jsonify, render_template
from flask_socketio import SocketIO, emit
from flask_cors import CORS

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Get the absolute path to the current directory
current_dir = os.path.dirname(os.path.abspath(__file__))
templates_dir = os.path.join(current_dir, 'templates')

app = Flask(__name__, template_folder=templates_dir)
app.config['SECRET_KEY'] = 'secret!'
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")


class TradingBot:
    def __init__(self):
        self.running = False
        self.backtest_mode = False
        self.symbol = "EURUSD"
        self.timeframes = {
            '5m': 5,
            '15m': 15,
            '30m': 30,
            '1h': 60,
            '2h': 120,
            '1d': 1440,
            '1w': 10080,
            '1M': 43200
        }
        self.current_timeframe = '5m'
        self.config = {"timeframe": self.current_timeframe}

        # Account in RANDS (ZAR)
        self.account = {
            "balance": 1000.0,
            "equity": 1000.0,
            "margin": 0.0,
            "total_profit": 0.0,
            "total_loss": 0.0
        }
        self.open_positions = {}
        self.historical_data = []
        self.index = 0
        self.current_dataset = None
        self.candle_counter = 0
        self.last_summary_time = None
        self.trades_history = []

        # MySQL connection
        try:
            self.conn = mysql.connector.connect(
                host="localhost",
                user="root",
                password="tehsrd35ytreGFDUTHD!!@@##",
                database="trading_bot"
            )
            logger.info("✅ MySQL connected successfully")

            # Create table if it doesn't exist
            cursor = self.conn.cursor()
            cursor.execute("""
                           CREATE TABLE IF NOT EXISTS historical_candles
                           (
                               id
                               INT
                               AUTO_INCREMENT
                               PRIMARY
                               KEY,
                               dataset_name
                               VARCHAR
                           (
                               100
                           ),
                               timestamp DATETIME,
                               open DECIMAL
                           (
                               10,
                               5
                           ),
                               high DECIMAL
                           (
                               10,
                               5
                           ),
                               low DECIMAL
                           (
                               10,
                               5
                           ),
                               close DECIMAL
                           (
                               10,
                               5
                           ),
                               volume DECIMAL
                           (
                               15,
                               2
                           ),
                               pair VARCHAR
                           (
                               20
                           ),
                               timeframe VARCHAR
                           (
                               10
                           ),
                               INDEX idx_dataset
                           (
                               dataset_name
                           ),
                               INDEX idx_timestamp
                           (
                               timestamp
                           )
                               )
                           """)
            self.conn.commit()
            logger.info("✅ Table 'historical_candles' ready")

        except Exception as e:
            logger.error(f"❌ MySQL connection failed: {e}")
            self.conn = None

    # ================= CSV =================
    def upload_csv(self, file, dataset):
        try:
            df = pd.read_csv(file)
            df.columns = [c.lower() for c in df.columns]

            # Check required columns
            required = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
            if not all(col in df.columns for col in required):
                missing = [col for col in required if col not in df.columns]
                return {"error": f"Missing columns: {missing}"}

            df['timestamp'] = pd.to_datetime(
                df['timestamp'],
                format='%d.%m.%Y %H:%M:%S.%f',
                errors='coerce'
            )

            # Remove invalid timestamps
            df = df.dropna(subset=['timestamp'])

            if len(df) == 0:
                return {"error": "No valid timestamps found"}

            data = [
                (
                    dataset,
                    row['timestamp'].to_pydatetime(),
                    float(row['open']),
                    float(row['high']),
                    float(row['low']),
                    float(row['close']),
                    float(row['volume']),
                    self.symbol,
                    self.current_timeframe
                )
                for _, row in df.iterrows()
            ]

            if not self.conn:
                return {"error": "Database not connected"}

            cursor = self.conn.cursor()
            cursor.executemany("""
                               INSERT INTO historical_candles
                               (dataset_name, timestamp, open, high, low, close, volume, pair, timeframe)
                               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                               """, data)
            self.conn.commit()

            return {"success": True, "count": len(data)}

        except Exception as e:
            logger.exception("UPLOAD ERROR")
            return {"error": str(e)}

    def load_dataset(self, dataset):
        if not self.conn:
            return False

        cursor = self.conn.cursor(dictionary=True)
        cursor.execute(
            "SELECT * FROM historical_candles WHERE dataset_name=%s ORDER BY timestamp ASC",
            (dataset,)
        )
        self.historical_data = cursor.fetchall()
        self.index = 0
        self.current_dataset = dataset if len(self.historical_data) > 0 else None

        if len(self.historical_data) > 0:
            logger.info(f"✅ Loaded {len(self.historical_data)} candles from '{dataset}'")
            return True
        else:
            logger.warning(f"⚠️ No data found for dataset '{dataset}'")
            return False

    # ================= TRADING STRATEGY =================
    def analyze_candle(self, candle):
        """Analyze candle and return trading signal with reasoning"""
        open_price = float(candle['open'])
        close_price = float(candle['close'])
        high_price = float(candle['high'])
        low_price = float(candle['low'])

        # ZAR CONVERSION - Multiply by 18.50 to convert to South African Rand
        ZAR_RATE = 18.50
        open_price = open_price * ZAR_RATE
        close_price = close_price * ZAR_RATE
        high_price = high_price * ZAR_RATE
        low_price = low_price * ZAR_RATE

        # Calculate candle body and wicks
        body = abs(close_price - open_price)
        total_range = high_price - low_price

        if total_range == 0:
            return "HOLD", "Zero range candle - no movement"

        # Simple trading logic with reasoning
        signal = None
        reasoning = ""

        # Bullish engulfing / Strong bullish candle
        if close_price > open_price and body > total_range * 0.7:
            signal = "BUY"
            reasoning = f"Strong bullish candle detected. Body: {body:.5f} ({body / total_range * 100:.1f}% of range). Closing price R{close_price:.5f} > opening price R{open_price:.5f}. Indicates strong buying pressure."

        # Bearish engulfing / Strong bearish candle
        elif close_price < open_price and body > total_range * 0.7:
            signal = "SELL"
            reasoning = f"Strong bearish candle detected. Body: {body:.5f} ({body / total_range * 100:.1f}% of range). Closing price R{close_price:.5f} < opening price R{open_price:.5f}. Indicates strong selling pressure."

        # Doji / Indecision - small body
        elif body < total_range * 0.1:
            signal = "HOLD"
            reasoning = f"Doji pattern detected. Very small body ({body:.5f}) indicates market indecision. Waiting for clearer signal."

        # Price near high - potential breakout
        elif close_price > (high_price - total_range * 0.2):
            signal = "BUY"
            reasoning = f"Price closing near high (R{close_price:.5f} vs high R{high_price:.5f}). Potential breakout to upside."

        # Price near low - potential breakdown
        elif close_price < (low_price + total_range * 0.2):
            signal = "SELL"
            reasoning = f"Price closing near low (R{close_price:.5f} vs low R{low_price:.5f}). Potential breakdown to downside."

        else:
            signal = "HOLD"
            reasoning = f"No clear signal. Range: R{total_range:.5f}, Body: R{body:.5f}. Waiting for stronger pattern."

        return signal, reasoning

    def execute_trade(self, signal, price, reasoning, timestamp):
        """Execute trade based on signal"""
        if signal == "HOLD":
            return None

        # Calculate position size (risk 2% of balance)
        risk_amount = self.account["balance"] * 0.02
        position_size = risk_amount / price  # Units to trade

        if signal == "BUY":
            trade = {
                "type": "BUY",
                "entry_price": price,
                "size": position_size,
                "timestamp": timestamp,
                "reasoning": reasoning,
                "stop_loss": price * 0.99,  # 1% stop loss
                "take_profit": price * 1.02  # 2% take profit
            }
            self.open_positions[str(timestamp)] = trade
            return trade

        elif signal == "SELL":
            trade = {
                "type": "SELL",
                "entry_price": price,
                "size": position_size,
                "timestamp": timestamp,
                "reasoning": reasoning,
                "stop_loss": price * 1.01,  # 1% stop loss
                "take_profit": price * 0.98  # 2% take profit
            }
            self.open_positions[str(timestamp)] = trade
            return trade

        return None

    def close_trade(self, trade, current_price, timestamp):
        """Close an open trade and calculate P&L"""
        if trade["type"] == "BUY":
            pnl = (current_price - trade["entry_price"]) * trade["size"]
        else:  # SELL
            pnl = (trade["entry_price"] - current_price) * trade["size"]

        # Update account balance
        self.account["balance"] += pnl

        # Track profit/loss totals
        if pnl > 0:
            self.account["total_profit"] += pnl
        else:
            self.account["total_loss"] += abs(pnl)

        self.account["equity"] = self.account["balance"]

        # Convert timestamps to strings
        entry_time_str = trade["timestamp"].strftime('%Y-%m-%d %H:%M:%S') if hasattr(trade["timestamp"],
                                                                                     'strftime') else str(
            trade["timestamp"])
        exit_time_str = timestamp if isinstance(timestamp, str) else (
            timestamp.strftime('%Y-%m-%d %H:%M:%S') if hasattr(timestamp, 'strftime') else str(timestamp))

        # Record trade result
        trade_result = {
            "type": trade["type"],
            "entry_price": trade["entry_price"],
            "exit_price": current_price,
            "pnl": pnl,
            "entry_time": entry_time_str,
            "exit_time": exit_time_str,
            "reasoning": trade["reasoning"]
        }
        self.trades_history.append(trade_result)

        return trade_result

    def check_open_positions(self, current_price, timestamp):
        """Check and close positions that hit stop loss or take profit"""
        closed_trades = []
        positions_to_remove = []

        # Convert timestamp to string for JSON if needed
        timestamp_str = timestamp.strftime('%Y-%m-%d %H:%M:%S') if hasattr(timestamp, 'strftime') else str(timestamp)

        for pos_time, trade in self.open_positions.items():
            # Check stop loss
            if trade["type"] == "BUY":
                if current_price <= trade["stop_loss"]:
                    result = self.close_trade(trade, trade["stop_loss"], timestamp_str)
                    closed_trades.append(result)
                    positions_to_remove.append(pos_time)
                elif current_price >= trade["take_profit"]:
                    result = self.close_trade(trade, trade["take_profit"], timestamp_str)
                    closed_trades.append(result)
                    positions_to_remove.append(pos_time)
            else:  # SELL
                if current_price >= trade["stop_loss"]:
                    result = self.close_trade(trade, trade["stop_loss"], timestamp_str)
                    closed_trades.append(result)
                    positions_to_remove.append(pos_time)
                elif current_price <= trade["take_profit"]:
                    result = self.close_trade(trade, trade["take_profit"], timestamp_str)
                    closed_trades.append(result)
                    positions_to_remove.append(pos_time)

        # Remove closed positions
        for pos_time in positions_to_remove:
            del self.open_positions[pos_time]

        return closed_trades

    def print_performance_summary(self):
        """Print performance summary"""
        total_trades = len(self.trades_history)
        winning_trades = [t for t in self.trades_history if t["pnl"] > 0]
        losing_trades = [t for t in self.trades_history if t["pnl"] < 0]

        win_rate = (len(winning_trades) / total_trades * 100) if total_trades > 0 else 0
        total_pnl = sum(t["pnl"] for t in self.trades_history)

        summary = {
            "total_trades": total_trades,
            "winning_trades": len(winning_trades),
            "losing_trades": len(losing_trades),
            "win_rate": win_rate,
            "total_profit": self.account["total_profit"],
            "total_loss": self.account["total_loss"],
            "net_pnl": total_pnl,
            "balance": self.account["balance"],
            "open_positions": len(self.open_positions)
        }

        socketio.emit("performance_summary", summary)
        return summary

    # ================= BOT =================
    def run_live(self):
        timeframe_minutes = self.timeframes.get(self.current_timeframe, 5)
        candles_processed = 0
        last_candle_time = None

        while self.running:
            try:
                # If dataset is loaded → use REAL data
                if self.historical_data and self.index < len(self.historical_data):
                    candle = self.historical_data[self.index]
                    current_price = float(candle['close'])
                    candle_time = candle['timestamp']

                    # Send candle info to UI
                    socketio.emit("candle_update", {
                        "timestamp": candle_time.strftime('%Y-%m-%d %H:%M:%S'),
                        "open": float(candle['open']),
                        "high": float(candle['high']),
                        "low": float(candle['low']),
                        "close": float(candle['close']),
                        "volume": float(candle['volume'])
                    })

                    # Check if we should process this candle based on timeframe
                    if last_candle_time is None:
                        last_candle_time = candle_time
                        should_process = True
                    else:
                        # Calculate time difference in minutes
                        time_diff = (candle_time - last_candle_time).total_seconds() / 60
                        should_process = time_diff >= timeframe_minutes

                    if should_process:
                        candles_processed += 1
                        last_candle_time = candle_time

                        # Analyze the candle
                        signal, reasoning = self.analyze_candle(candle)

                        # Send analysis to UI
                        analysis_msg = f"🔍 [{candle_time.strftime('%H:%M:%S')}] Analysis: {signal} | Price: R{current_price:.5f}"
                        socketio.emit("update", {"message": analysis_msg, "type": "analysis"})

                        # Check and close existing positions
                        closed_trades = self.check_open_positions(current_price, candle_time)

                        # Report closed trades
                        for trade_result in closed_trades:
                            trade_msg = f"📊 TRADE CLOSED: {trade_result['type']} | P&L: R{trade_result['pnl']:.2f} | {'✅ PROFIT' if trade_result['pnl'] > 0 else '❌ LOSS'}"
                            socketio.emit("update", {"message": trade_msg, "type": "trade"})
                            socketio.emit("trade_update", trade_result)

                        # Execute new trade if signal is BUY or SELL
                        if signal in ["BUY", "SELL"]:
                            trade = self.execute_trade(signal, current_price, reasoning, candle_time)
                            if trade:
                                trade_copy = trade.copy()
                                if 'timestamp' in trade_copy and hasattr(trade_copy['timestamp'], 'strftime'):
                                    trade_copy['timestamp'] = trade_copy['timestamp'].strftime('%Y-%m-%d %H:%M:%S')

                                trade_msg = f"🚀 NEW TRADE: {trade['type']} @ R{trade['entry_price']:.5f}"
                                socketio.emit("update", {"message": trade_msg, "type": "trade"})
                                socketio.emit("trade_update", trade_copy)

                        # Send account updates
                        socketio.emit("account_update", self.account)

                        # Send performance summary every 12 candles
                        if candles_processed % 12 == 0 and candles_processed > 0:
                            self.print_performance_summary()

                    self.index += 1

                    # Loop back to start if we reach the end
                    # Stop when we reach the end
                    if self.index >= len(self.historical_data):
                        self.running = False
                        socketio.emit("update", {"message": "✅ Reached end of dataset. Bot stopped automatically."})
                        socketio.emit("update", {"message": f"📊 Final Balance: R{self.account['balance']:.2f}"})
                        self.print_performance_summary()
                        break

                else:
                    # No dataset loaded - show error and stop
                    msg = f"❌ ERROR: No dataset loaded! Please upload a CSV file first."
                    socketio.emit("update", {"message": msg, "type": "error"})
                    socketio.emit("update", {"message": "🛑 Bot stopped - no data available", "type": "error"})
                    self.running = False
                    break

                time.sleep(0.5)

            except Exception as e:
                logger.error(f"Live bot error: {e}")
                socketio.emit("update", {"message": f"❌ Error: {e}", "type": "error"})
                time.sleep(1)

    def run_backtest(self):
        start_balance = self.account["balance"]
        timeframe_minutes = self.timeframes.get(self.current_timeframe, 5)
        candles_processed = 0
        last_candle_time = None
        total_candles = len(self.historical_data)

        while self.backtest_mode and self.index < total_candles:
            try:
                candle = self.historical_data[self.index]
                current_price = float(candle['close'])
                candle_time = candle['timestamp']

                # Check timeframe for processing
                if last_candle_time is None:
                    last_candle_time = candle_time
                    should_process = True
                else:
                    time_diff = (candle_time - last_candle_time).total_seconds() / 60
                    should_process = time_diff >= timeframe_minutes

                if should_process:
                    candles_processed += 1
                    last_candle_time = candle_time

                    # Analyze candle
                    signal, reasoning = self.analyze_candle(candle)

                    # Check existing positions
                    closed_trades = self.check_open_positions(current_price, candle_time)

                    for trade_result in closed_trades:
                        socketio.emit("trade_update", trade_result)

                    # Execute new trade
                    if signal in ["BUY", "SELL"]:
                        trade = self.execute_trade(signal, current_price, reasoning, candle_time)
                        if trade:
                            trade_copy = trade.copy()
                            if 'timestamp' in trade_copy and hasattr(trade_copy['timestamp'], 'strftime'):
                                trade_copy['timestamp'] = trade_copy['timestamp'].strftime('%Y-%m-%d %H:%M:%S')
                            socketio.emit("trade_update", trade_copy)

                    # Send account updates
                    socketio.emit("account_update", self.account)

                    # Progress update
                    progress = (self.index / total_candles) * 100
                    socketio.emit("backtest_progress", {"progress": progress, "candles": candles_processed})

                self.index += 1
                time.sleep(0.01)

            except Exception as e:
                logger.error(f"Backtest error: {e}")
                break

        # Backtest complete
        final_pnl = self.account["balance"] - start_balance
        summary = self.print_performance_summary()
        summary["final_pnl"] = final_pnl
        summary["start_balance"] = start_balance
        summary["candles_processed"] = candles_processed
        socketio.emit("backtest_complete", summary)

        self.backtest_mode = False
        self.running = False


bot = TradingBot()


# ================= ROUTES =================

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/upload_csv", methods=["POST"])
def upload():
    try:
        if 'file' not in request.files:
            return jsonify({"error": "No file received"}), 400

        file = request.files['file']
        dataset_name = request.form.get("dataset_name", "default")

        if file.filename == "":
            return jsonify({"error": "Empty filename"}), 400

        result = bot.upload_csv(file, dataset_name)

        if result.get("error"):
            return jsonify({"error": result["error"]}), 400

        return jsonify({"message": f"✅ Uploaded {result['count']} rows successfully", "count": result['count']})

    except Exception as e:
        logger.exception("UPLOAD ERROR")
        return jsonify({"error": str(e)}), 500


@app.route("/api/run_backtest", methods=["POST"])
def backtest():
    try:
        name = request.json.get("dataset_name")

        if not name:
            return jsonify({"error": "Dataset name required"}), 400

        if not bot.load_dataset(name):
            return jsonify({"error": f"Dataset '{name}' not found or empty"}), 400

        # Reset account for backtest
        bot.account = {
            "balance": 1000.0,
            "equity": 1000.0,
            "margin": 0.0,
            "total_profit": 0.0,
            "total_loss": 0.0
        }
        bot.open_positions = {}
        bot.trades_history = []
        bot.index = 0
        bot.candle_counter = 0
        bot.backtest_mode = True

        thread = threading.Thread(target=bot.run_backtest, daemon=True)
        thread.start()

        return jsonify(
            {"status": "started", "message": f"Backtest started on '{name}' with {bot.current_timeframe} timeframe"})

    except Exception as e:
        logger.exception("BACKTEST ERROR")
        return jsonify({"error": str(e)}), 500


@app.route("/api/start_bot", methods=["POST"])
def start():
    try:
        dataset = request.json.get("dataset_name", None)

        # Load dataset if provided
        if dataset:
            if not bot.load_dataset(dataset):
                return jsonify({"error": f"Dataset '{dataset}' not found"}), 400

        if bot.running:
            return jsonify({"status": "already_running", "message": "Bot is already running"})

        # Reset account for live trading
        bot.account = {
            "balance": 1000.0,
            "equity": 1000.0,
            "margin": 0.0,
            "total_profit": 0.0,
            "total_loss": 0.0
        }
        bot.open_positions = {}
        bot.trades_history = []
        bot.index = 0
        bot.candle_counter = 0
        bot.running = True
        bot.backtest_mode = False

        thread = threading.Thread(target=bot.run_live, daemon=True)
        thread.start()

        return jsonify({"status": "running",
                        "message": f"Bot started with dataset: {dataset if dataset else 'simulation'} on {bot.current_timeframe} timeframe"})

    except Exception as e:
        logger.exception("START ERROR")
        return jsonify({"error": str(e)}), 500


@app.route("/api/stop_bot", methods=["POST"])
def stop():
    bot.running = False
    bot.backtest_mode = False
    return jsonify({"status": "stopped", "message": "Bot stopped successfully"})


@app.route("/api/set_timeframe", methods=["POST"])
def set_tf():
    tf = request.json.get("timeframe")
    if tf in bot.timeframes:
        bot.current_timeframe = tf
        bot.config["timeframe"] = tf
        return jsonify({"message": f"Timeframe set to {tf} ({bot.timeframes[tf]} minutes)", "current": tf})
    return jsonify({"error": f"Invalid timeframe. Choose from: {list(bot.timeframes.keys())}"}), 400


@app.route("/api/get_timeframes", methods=["GET"])
def get_timeframes():
    return jsonify({"timeframes": list(bot.timeframes.keys()), "current": bot.current_timeframe})


@app.route("/api/emergency_flatten", methods=["POST"])
def flatten():
    count = len(bot.open_positions)
    bot.open_positions = {}
    return jsonify({"message": f"All {count} positions cleared"})


@app.route("/api/account_status", methods=["GET"])
def account_status():
    return jsonify(bot.account)


@app.route("/api/trades_history", methods=["GET"])
def trades_history():
    return jsonify({"trades": bot.trades_history[-50:]})


if __name__ == "__main__":
    print("=" * 60)
    print("🚀 TRADING BOT WITH 5-MINUTE CANDLE ANALYSIS")
    print("=" * 60)
    print(f"📍 Server: http://127.0.0.1:5000")
    print(f"📁 Template folder: {templates_dir}")
    print(f"✅ Templates exist: {os.path.exists(templates_dir)}")
    print(f"✅ Index.html exists: {os.path.exists(os.path.join(templates_dir, 'index.html'))}")
    print("=" * 60)
    print("💰 Trading in South African Rand (ZAR)")
    print("📊 Starting balance: R1000.00")
    print("⏰ Default timeframe: 5 minutes")
    print("=" * 60)
    socketio.run(app, debug=False, allow_unsafe_werkzeug=True, host='127.0.0.1', port=5000)