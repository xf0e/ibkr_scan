import threading
import time
import pandas as pd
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
        # Synchronization event to manage the scanning loop
        self.scan_completed_event = threading.Event()
        # State flag to prevent duplicate scans
        self.is_scanner_active = False

    # --- EWrapper Callbacks ---

    def nextValidId(self, orderId: int):
        """Called upon successful connection."""
        super().nextValidId(orderId)
        self.next_req_id = orderId
        print(f"Connected to IBKR. Next Valid ID: {self.next_req_id}")

    def error(self, *args):
        """Catches errors and informational messages from TWS."""
        # The first three arguments are typically reqId, errorCode, and errorString
        reqId, errorCode, errorString = args[0], args[2], args[3]
        # Informational messages that can be ignored
        if errorCode in [2104, 2106, 2158]:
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
                'ask_price': 'N/A'
            }

    def scannerDataEnd(self, reqId: int):
        """Called when the scanner has returned all results."""
        super().scannerDataEnd(reqId)
        print("--> Scanner data received. Cancelling scan and requesting market data.")
        # The scanner subscription is no longer needed, cancel it.
        self.cancelScannerSubscription(reqId)

        with self.data_lock:
            # Request market data for each stock found
            for rank, data in self.scanner_results.items():
                contract = Contract()
                contract.symbol = data['symbol']
                contract.secType = "STK"
                contract.exchange = "SMART"
                contract.currency = "USD"

                # Request market data
                self.reqMktData(self.next_req_id, contract, "", False, False, [])
                # Map this new request ID back to our internal rank ID
                self.req_id_to_rank[self.next_req_id] = rank
                self.next_req_id += 1

        # Signal that this part of the process is complete
        self.is_scanner_active = False
        self.scan_completed_event.set()

    def tickPrice(self, reqId, tickType, price, attrib):
        """Callback for receiving price updates (tickType 2 = ask)."""
        if tickType == 2 and price > 0:
            with self.data_lock:
                if reqId in self.req_id_to_rank:
                    rank = self.req_id_to_rank[reqId]
                    if rank in self.scanner_results:
                        self.scanner_results[rank]['ask_price'] = price

    def tickSize(self, reqId, tickType, size):
        """Callback for receiving volume updates (tickType 8 = volume)."""
        if tickType == 8:
            with self.data_lock:
                if reqId in self.req_id_to_rank:
                    rank = self.req_id_to_rank[reqId]
                    if rank in self.scanner_results:
                        self.scanner_results[rank]['volume'] = size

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

        # Configure scanner
        scan_sub = ScannerSubscription()
        scan_sub.instrument = "STK"
        scan_sub.locationCode = "STK.US.MAJOR"
        scan_sub.scanCode = "TOP_PERC_GAIN"
        scan_sub.abovePrice = MIN_PRICE
        scan_sub.belowPrice = MAX_PRICE
        scan_sub.aboveVolume = MIN_VOLUME

        self.reqScannerSubscription(self.next_req_id, scan_sub, [], [])
        self.next_req_id += 1

    def shutdown(self):
        """Cancels all subscriptions and disconnects."""
        print("Shutting down...")
        # Cancel any active market data subscriptions
        with self.data_lock:
            for reqId in self.req_id_to_rank.keys():
                self.cancelMktData(reqId)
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
                'symbol': 'Stock Name',
                'volume': 'Volume',
                'ask_price': 'Last Ask Price',
                'gain': 'Percentage Gain'
            })
            # Formatting
            df['Last Ask Price'] = pd.to_numeric(df['Last Ask Price'], errors='coerce').apply(
                lambda x: f"${x:.2f}" if pd.notna(x) else 'N/A')
            df['Percentage Gain'] = pd.to_numeric(df['Percentage Gain'], errors='coerce').apply(
                lambda x: f"{x:.2f}%" if pd.notna(x) else 'N/A')

            print("\n--- Top Percentage Gainers (Updated) ---")
            print(df[['Stock Name', 'Volume', 'Last Ask Price', 'Percentage Gain']].to_string(index=False))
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
