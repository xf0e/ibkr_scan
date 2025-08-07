import threading
import time
import pandas as pd
from datetime import datetime, timedelta
from ibapi.client import EClient
from ibapi.wrapper import EWrapper
from ibapi.contract import Contract
from ibapi.scanner import ScannerSubscription

# --- Configuration ---
# Set your IBKR socket port (7497 for TWS, 4002 for Gateway)
IB_PORT = 4002
# How often to run a new scan (in seconds).
# NOTE: 5-15 minutes (300-900 seconds) is a reasonable interval.
SCAN_REFRESH_INTERVAL_SECONDS = 300
# Scanner filters
MIN_PRICE = 2
MAX_PRICE = 100
MIN_VOLUME = 2000000
# Historical data config
AVG_VOLUME_DAYS = 20


class TopGainersScanner(EWrapper, EClient):
    """
    A class to connect to IBKR, scan for top % gainers,
    and retrieve real-time data for them.
    """

    def __init__(self):
        EClient.__init__(self, self)
        # --- Data Storage and State Management ---
        self.next_req_id = 0
        # A thread-safe lock for data structures
        self.data_lock = threading.Lock()
        # Dictionary to hold all data, keyed by a unique ID (rank)
        self.scanner_results = {}
        # Mappings to link request IDs back to our internal rank ID
        self.req_id_to_rank = {}
        # Store historical data bars temporarily
        self.historical_data_storage = {}
        # Synchronization event to manage the scanning loop
        self.scan_completed_event = threading.Event()
        # State flag to prevent duplicate scans
        self.is_scanner_active = False
        self.scanner_req_id = -1

    # --- EWrapper Callbacks ---

    def nextValidId(self, orderId: int):
        """Called upon successful connection."""
        super().nextValidId(orderId)
        self.next_req_id = orderId
        print(f"Connected to IBKR. Next Valid ID: {self.next_req_id}")

    def error(self, reqId, errorCode, errorString, *args):
        """Catches errors and informational messages from TWS."""
        # Informational messages that can usually be ignored
        if errorCode in [2104, 2106, 2109, 2158, 2168, 2169, 321]:
            # 2104: Market data farm connection is OK
            # 2106: HMDS data farm connection is OK
            # 2109: Order Event
            # 2158: Sec-def data farm connection is OK
            # 2168: Unable to subscribe to scanner
            # 2169: Unable to unsubscribe to scanner
            # 321: Error processing request
            # print(f"INFO {errorCode}: {errorString}") # Uncomment for verbose info
            pass
        else:
            print(f"Error. Id: {reqId}, Code: {errorCode}, Msg: {errorString}")

    def scannerData(self, reqId, rank, contractDetails, distance, benchmark, projection, legsStr):
        """Callback for receiving scanner results."""
        super().scannerData(reqId, rank, contractDetails, distance, benchmark, projection, legsStr)

        # --- FIX: Handle cases where 'distance' is not a valid number ---
        try:
            percent_gain = float(distance) * 100
        except ValueError:
            percent_gain = 0.0  # Default to 0.0 if conversion fails

        with self.data_lock:
            # Store initial data using the rank as a unique key
            self.scanner_results[rank] = {
                'symbol': contractDetails.contract.symbol,
                'gain': percent_gain,
                'volume': 'N/A',
                'ask_price': 'N/A',
                'avg_volume': 'N/A',
                'volume_ratio': 'N/A',
                'open_price': 'N/A',
                'change': 'N/A',
                'change_pct': 'N/A'
            }

    def scannerDataEnd(self, reqId: int):
        """Called when the scanner has returned all results."""
        super().scannerDataEnd(reqId)
        print("--> Scanner data received. Cancelling scan and requesting additional data.")
        self.cancelScannerSubscription(reqId)

        with self.data_lock:
            for rank, data in self.scanner_results.items():
                contract = Contract()
                contract.symbol = data['symbol']
                contract.secType = "STK"
                contract.exchange = "SMART"
                contract.currency = "USD"

                # 1. Request market data for real-time updates
                mkt_data_req_id = self.next_req_id
                self.reqMktData(mkt_data_req_id, contract, "", False, False, [])
                self.req_id_to_rank[mkt_data_req_id] = (rank, 'mkt_data')
                self.next_req_id += 1

                # 2. Request historical data for avg volume calculation
                hist_avg_vol_req_id = self.next_req_id
                end_date_str = datetime.now().strftime("%Y%m%d %H:%M:%S")
                self.reqHistoricalData(
                    hist_avg_vol_req_id,
                    contract,
                    end_date_str,
                    f"{AVG_VOLUME_DAYS} D",
                    "1 day",
                    "TRADES",
                    1,
                    1,
                    False,
                    []
                )
                self.req_id_to_rank[hist_avg_vol_req_id] = (rank, 'hist_avg_vol')
                self.next_req_id += 1

                # 3. Request historical data for today's open price
                hist_open_price_req_id = self.next_req_id
                self.reqHistoricalData(
                    hist_open_price_req_id,
                    contract,
                    end_date_str,
                    "1 D",
                    "1 day",
                    "TRADES",
                    1,
                    1,
                    False,
                    []
                )
                self.req_id_to_rank[hist_open_price_req_id] = (rank, 'hist_open_price')
                self.next_req_id += 1

        self.is_scanner_active = False
        self.scan_completed_event.set()

    def historicalData(self, reqId: int, bar):
        """Callback for receiving historical data bars."""
        if reqId not in self.historical_data_storage:
            self.historical_data_storage[reqId] = []
        self.historical_data_storage[reqId].append(bar)

    def historicalDataEnd(self, reqId: int, start: str, end: str):
        """Called when all historical data bars have been received."""
        super().historicalDataEnd(reqId, start, end)
        with self.data_lock:
            if reqId not in self.req_id_to_rank:
                return

            rank, req_type = self.req_id_to_rank[reqId]
            if rank is None or rank not in self.scanner_results:
                # Clean up if rank is no longer valid
                self.historical_data_storage.pop(reqId, None)
                self.req_id_to_rank.pop(reqId, None)
                return

            historical_bars = self.historical_data_storage.pop(reqId, [])
            if not historical_bars:
                return

            if req_type == 'hist_avg_vol':
                total_volume = sum(b.volume for b in historical_bars)
                avg_volume = total_volume / len(historical_bars) if historical_bars else 0
                self.scanner_results[rank]['avg_volume'] = avg_volume
                current_volume = self.scanner_results[rank].get('volume')
                if isinstance(current_volume, (int, float)) and avg_volume > 0:
                    self.scanner_results[rank]['volume_ratio'] = (current_volume / avg_volume)

            elif req_type == 'hist_open_price':
                open_price = historical_bars[0].open
                self.scanner_results[rank]['open_price'] = open_price
                ask_price = self.scanner_results[rank].get('ask_price')
                if isinstance(ask_price, (int, float)) and open_price > 0:
                    change = ask_price - open_price
                    change_pct = (change / open_price) * 100
                    self.scanner_results[rank]['change'] = change
                    self.scanner_results[rank]['change_pct'] = change_pct

            # Clean up req_id_to_rank after processing
            self.req_id_to_rank.pop(reqId, None)


    def tickPrice(self, reqId, tickType, price, attrib):
        """Callback for receiving price updates (tickType 2 = ask)."""
        if tickType == 2 and price > 0:
            with self.data_lock:
                if reqId in self.req_id_to_rank:
                    rank, _ = self.req_id_to_rank[reqId]
                    if rank in self.scanner_results:
                        self.scanner_results[rank]['ask_price'] = price
                        # Update change and change_pct if open_price is available
                        open_price = self.scanner_results[rank].get('open_price')
                        if isinstance(open_price, (int, float)) and open_price > 0:
                            change = price - open_price
                            change_pct = (change / open_price) * 100
                            self.scanner_results[rank]['change'] = change
                            self.scanner_results[rank]['change_pct'] = change_pct

    def tickSize(self, reqId, tickType, size):
        """Callback for receiving volume updates (tickType 8 = volume)."""
        if tickType == 8:
            with self.data_lock:
                if reqId in self.req_id_to_rank:
                    rank, _ = self.req_id_to_rank[reqId]
                    if rank in self.scanner_results:
                        self.scanner_results[rank]['volume'] = size
                        # Update volume ratio if avg volume is available
                        avg_volume = self.scanner_results[rank].get('avg_volume')
                        if isinstance(avg_volume, (int, float)) and avg_volume > 0:
                            ratio = (size / avg_volume)
                            self.scanner_results[rank]['volume_ratio'] = ratio

    # --- Main Logic ---

    def start_scanner(self):
        """Configures and starts the market scanner subscription."""
        if self.is_scanner_active:
            print("--> Scan is already in progress.")
            return

        print("--> Starting new scan...")
        self.is_scanner_active = True
        self.scan_completed_event.clear()

        # Clear previous results before starting a new scan
        with self.data_lock:
            self.scanner_results.clear()
            self.req_id_to_rank.clear()
            self.historical_data_storage.clear()

        # Configure scanner
        scan_sub = ScannerSubscription()
        scan_sub.instrument = "STK"
        scan_sub.locationCode = "STK.US.MAJOR"
        scan_sub.scanCode = "TOP_PERC_GAIN"
        scan_sub.abovePrice = MIN_PRICE
        scan_sub.belowPrice = MAX_PRICE
        scan_sub.aboveVolume = MIN_VOLUME

        self.scanner_req_id = self.next_req_id
        self.reqScannerSubscription(self.scanner_req_id, scan_sub, [], [])
        self.next_req_id += 1

    def shutdown(self):
        """Cancels all subscriptions and disconnects."""
        print("Shutting down...")
        # Cancel any active market data subscriptions
        with self.data_lock:
            # Iterate over a copy of keys, as the dictionary may be modified
            for reqId, (_, req_type) in list(self.req_id_to_rank.items()):
                if req_type == 'mkt_data':
                    try:
                        self.cancelMktData(reqId)
                    except Exception as e:
                        print(f"Error cancelling market data for reqId {reqId}: {e}")

        # Cancel the scanner subscription if it's active
        if self.is_scanner_active and self.scanner_req_id != -1:
            self.cancelScannerSubscription(self.scanner_req_id)

        time.sleep(1)  # Allow time for cancellations to process
        self.disconnect()
        print("Disconnected.")


def display_data_loop(app: TopGainersScanner):
    """A loop to continuously display the collected data in a table."""
    while True:
        time.sleep(10)  # Display update interval
        with app.data_lock:
            if not app.scanner_results:
                continue

            # Sort by rank (the dictionary key)
            sorted_ranks = sorted(app.scanner_results.keys())
            data_for_df = [app.scanner_results[rank] for rank in sorted_ranks]

        if data_for_df:
            df = pd.DataFrame(data_for_df)
            df = df.rename(columns={
                'symbol': 'Stock',
                'ask_price': 'Price',
                'change': 'Change',
                'change_pct': '% Change',
                'volume': 'Volume',
                'avg_volume': 'Avg Vol',
                'volume_ratio': 'Vol Ratio'
            })
            # Formatting and Sorting
            df['Price'] = pd.to_numeric(df['Price'], errors='coerce')
            df['Change'] = pd.to_numeric(df['Change'], errors='coerce')
            df['% Change'] = pd.to_numeric(df['% Change'], errors='coerce')

            # Sort by '% Change' descending, handling NaNs
            df = df.sort_values(by='% Change', ascending=False, na_position='last').reset_index(drop=True)

            # Apply display formatting after sorting
            df['Price'] = df['Price'].apply(lambda x: f"${x:.2f}" if pd.notna(x) else 'N/A')
            df['Change'] = df['Change'].apply(lambda x: f"{x:+.2f}" if pd.notna(x) else 'N/A')
            df['% Change'] = df['% Change'].apply(lambda x: f"{x:+.2f}%" if pd.notna(x) else 'N/A')
            df['Avg Vol'] = pd.to_numeric(df['Avg Vol'], errors='coerce').apply(
                lambda x: f"{x:,.0f}" if pd.notna(x) else 'N/A')
            df['Vol Ratio'] = pd.to_numeric(df['Vol Ratio'], errors='coerce').apply(
                lambda x: f"{x:.2f}x" if pd.notna(x) else 'N/A')


            print("\n--- Top Percentage Gainers (Updated) ---")
            print(df[['Stock', 'Price', 'Change', '% Change', 'Volume', 'Avg Vol', 'Vol Ratio']].to_string(index=False))
            print("------------------------------------------")


def main():
    """Main execution function."""
    app = TopGainersScanner()
    app.connect("127.0.0.1", IB_PORT, clientId=1)

    # Start the API client in a separate thread
    api_thread = threading.Thread(target=app.run, daemon=True)
    api_thread.start()

    # Wait for connection to be established
    print("Waiting for connection...")
    time.sleep(3)

    # Start the data display loop
    display_thread = threading.Thread(target=display_data_loop, args=(app,), daemon=True)
    display_thread.start()

    try:
        # Main loop to periodically run the scanner
        while True:
            app.start_scanner()

            # Wait for the scan to fully complete before sleeping
            app.scan_completed_event.wait()

            print(f"--> Main loop waiting for {SCAN_REFRESH_INTERVAL_SECONDS} seconds...")
            time.sleep(SCAN_REFRESH_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nProgram terminated by user.")
    finally:
        app.shutdown()


if __name__ == "__main__":
    main()
