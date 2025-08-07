from ibapi.client import EClient
from ibapi.wrapper import EWrapper
from ibapi.contract import Contract
import pandas as pd
import threading
import time
from datetime import datetime


class IBApi(EWrapper, EClient):
    def __init__(self):
        EClient.__init__(self, self)
        self.data = {}
        self.df = pd.DataFrame(columns=['Symbol', 'Last Price', 'Change', 'Change %'])
        self.next_req_id = 1
        self.lock = threading.Lock()

    def nextValidId(self, orderId):
        super().nextValidId(orderId)
        self.next_req_id = orderId
        print("Connected to IBKR API")
        self.start_market_scan()

    def start_market_scan(self):
        # Request market scanners for top gainers
        from ibapi.scanner import ScannerSubscription
        scan_sub = ScannerSubscription()
        scan_sub.instrument = "STK"
        scan_sub.locationCode = "STK.US.MAJOR"
        scan_sub.scanCode = "TOP_PERC_GAIN"

        self.reqScannerSubscription(self.next_req_id, scan_sub, [], [])
        self.next_req_id += 1

    def scannerData(self, reqId, rank, contractDetails, distance,
                    benchmark, projection, legsStr):
        if rank < 20:  # Limit to top 20 stocks
            contract = contractDetails.contract
            symbol = contract.symbol

            # Store contract info for later use
            self.data[contract.conId] = {
                'symbol': symbol,
                'contract': contract,
                'last_price': 0,
                'open_price': 0,
                'change': 0,
                'change_pct': 0
            }

            # Request market data for this stock
            self.reqMktData(contract.conId, contract, "", False, False, [])

            # Request historical data to get opening price
            self.reqHistoricalData(
                contract.conId + 1000000,  # Different reqId
                contract,
                "",
                "1 D",
                "1 day",
                "TRADES",
                1,
                1,
                False,
                []
            )

    def scannerDataEnd(self, reqId):
        print("Scanner data received. Starting real-time updates...")
        # Refresh scanner data every 30 seconds
        threading.Timer(30, self.start_market_scan).start()

    def tickPrice(self, reqId, tickType, price, attrib):
        if reqId in self.data and tickType == 4:  # Last price
            with self.lock:
                self.data[reqId]['last_price'] = price
                self.update_dataframe(reqId)

    def historicalData(self, reqId, bar):
        # This is the opening price from historical data
        original_req_id = reqId - 1000000
        if original_req_id in self.data:
            with self.lock:
                self.data[original_req_id]['open_price'] = bar.open
                self.update_dataframe(original_req_id)

    def historicalDataEnd(self, reqId, startDateStr, endDateStr):
        pass

    def update_dataframe(self, reqId):
        item = self.data[reqId]
        if item['last_price'] > 0 and item['open_price'] > 0:
            change = item['last_price'] - item['open_price']
            change_pct = (change / item['open_price']) * 100

            # Update data
            item['change'] = change
            item['change_pct'] = change_pct

            # Update DataFrame
            self.df = self.df[self.df['Symbol'] != item['symbol']]  # Remove existing
            new_row = pd.DataFrame([{
                'Symbol': item['symbol'],
                'Last Price': round(item['last_price'], 2),
                'Change': round(change, 2),
                'Change %': round(change_pct, 2)
            }])
            self.df = pd.concat([self.df, new_row], ignore_index=True)

            # Sort by Change % descending
            self.df = self.df.sort_values(by='Change %', ascending=False).reset_index(drop=True)

    def print_table(self):
        with self.lock:
            print("\033[H\033[J", end="")  # Clear screen
            print(f"Fastest Gaining Stocks - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("=" * 60)
            if not self.df.empty:
                print(self.df.to_string(index=False))
            else:
                print("Loading data...")


def main():
    app = IBApi()

    # Connect to IBKR API (TWS Paper Trading)
    print("Connecting to IBKR API...")
    app.connect("127.0.0.1", 4002, 1000)  # Use 7496 for live trading

    # Start API thread
    api_thread = threading.Thread(target=app.run)
    api_thread.daemon = True
    api_thread.start()

    # Wait for connection
    time.sleep(2)

    # Print updated table every second
    try:
        while True:
            app.print_table()
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nDisconnecting...")
        app.disconnect()


if __name__ == "__main__":
    main()
