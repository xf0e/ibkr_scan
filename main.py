import collections
import time
from datetime import datetime, timedelta

from ibapi.client import EClient
from ibapi.wrapper import EWrapper
from ibapi.contract import Contract
from ibapi.scanner import ScannerSubscription
from ibapi.tag_value import TagValue
from ibapi.common import TickerId

# Konfiguration
IB_HOST = '127.0.0.1'  # Standard TWS/IB Gateway Host
IB_PORT = 4002 #7496         # Standard TWS Port (7496 für Paper Trading, 7497 für Live)
IB_CLIENT_ID = 2      # Eine eindeutige Client ID

SCANNER_DELAY_SECONDS = 30 # Verzögerung zwischen Scanner-Anfragen (5 Minuten)
DATA_FETCH_DELAY_SECONDS = 0.5 # Verzögerung zwischen einzelnen historischen Datenanfragen, um Ratenbegrenzungen zu vermeiden

# Historische Tage für Durchschnittsvolumenberechnung
AVG_VOLUME_DAYS = 20

class IBSecurityScanner(EWrapper, EClient):
    def __init__(self):
        EClient.__init__(self, self)
        self.contract_details_queue = collections.deque()
        self.historical_data_queue = {}
        self.scanner_results = {}
        self.next_valid_order_id = -1
        self.req_id_counter = 0

        self.data_stream_active = False
        self.current_volume_data = {} # Speichert das aktuellste Volumen (für Ticker, die abonniert sind)

    def nextValidId(self, orderId: int):
        super().nextValidId(orderId)
        self.next_valid_order_id = orderId
        print(f"Next Valid ID: {orderId}")
        self.start_scanner()

    # def error(self, reqId: TickerId, errorCode: int, errorString: str, advancedOrderRejectJson=""):
    #     print(f"Error. Id: {reqId}, Code: {errorCode}, Msg: {errorString}")
    #     # Spezialfall für Ratenbegrenzung
    #     if errorCode == 162 or errorCode == 2104: # 162: "Historical market data service error" (often rate limit), 2104: "A request has been cancelled" (often due to too many requests)
    #         print(f"Rate limit hit for request {reqId}. Waiting before retrying or slowing down.")
    #         # Hier könnten Sie eine Logik zum Verlangsamen implementieren, z.B. eine exponentielle Rücknahme
    #     if errorCode == 2100: # Connectivity issue
    #         print("Connectivity issue. Attempting to reconnect or exiting.")
    #         self.disconnect() # Versuchen Sie eine erneute Verbindung außerhalb dieser Methode

    def connectionClosed(self):
        super().connectionClosed()
        print("Connection closed.")
        self.data_stream_active = False

    def contractDetails(self, reqId: int, contractDetails):
        super().contractDetails(reqId, contractDetails)
        # print(f"Contract Details: {contractDetails.contract.symbol}")
        self.contract_details_queue.append(contractDetails)

    def historicalData(self, reqId: int, bar):
        # print(f"Historical Data: {bar.date}, {bar.volume}")
        if reqId not in self.historical_data_queue:
            self.historical_data_queue[reqId] = []
        self.historical_data_queue[reqId].append(bar)

    def historicalDataEnd(self, reqId: int, start: str, end: str):
        super().historicalDataEnd(reqId, start, end)
        print(f"Historical Data End. ReqId: {reqId} from {start} to {end}.")
        # Signal, dass die historischen Daten für diese ReqId vollständig sind
        # Die Verarbeitung erfolgt außerhalb dieser Methode, wenn die Daten gesammelt sind.

    def tickByTickAllLast(self, reqId: int, tickType: int, time: int, price: float, size: int,
                          tickAttribLast, exchange: str, specialConditions: str):
        # Echtzeit-Tick-Daten für Volumen
        # Dieser Handler wird aufgerufen, wenn Sie reqTickByTickData mit 'AllLast' verwenden.
        # Wichtig: 'size' repräsentiert die Größe des letzten Trades.
        # Um das *Gesamtvolumen* zu verfolgen, müssen Sie dies akkumulieren.
        # IB bietet nicht direkt ein "current day volume" in tick-by-tick,
        # sondern eher die einzelnen Trades. Für ein Tagesvolumen müsste man
        # eine Akkumulation ab Mitternacht implementieren oder reqMktData verwenden.

        # Für Einfachheit und Ratenbegrenzung könnten wir hier den Fokus auf `reqMktData` legen,
        # da es ein kumuliertes Volumen Feld (FIELD_VOLUME) hat.
        # Wenn Sie wirklich *Echtzeit* Tick-für-Tick-Trades wollen, müssten Sie eine
        # komplexere Logik zur Volumenakkumulation implementieren.
        pass

    def tickPrice(self, reqId: TickerId, field: int, price: float, attrib):
        super().tickPrice(reqId, field, price, attrib)
        # print(f"Tick Price. ReqId: {reqId}, Field: {field}, Price: {price}")

    def tickSize(self, reqId: TickerId, field: int, size: int):
        super().tickSize(reqId, field, size)
        # Feld 86 ist das Tagesvolumen (FIELD_VOLUME)
        if field == 86:
            self.current_volume_data[reqId] = size
            print(f"Current Volume for ReqId {reqId}: {size}")

    def scannerData(self, reqId: int, rank: int, contractDetails, distance: str, benchmark: str, projection: str,
                    legsStr: str):
        super().scannerData(reqId, rank, contractDetails, distance, benchmark, projection, legsStr)
        symbol = contractDetails.contract.symbol
        print(f"Scanner Data: Rank {rank}, Symbol: {symbol}, Exchange: {contractDetails.contract.exchange}")
        if reqId not in self.scanner_results:
            self.scanner_results[reqId] = []
        self.scanner_results[reqId].append(contractDetails.contract)

    def scannerDataEnd(self, reqId: int):
        super().scannerDataEnd(reqId)
        print(f"Scanner Data End. ReqId: {reqId}.")
        # Hier können wir die Verarbeitung der Scanner-Ergebnisse starten

    def get_next_req_id(self):
        self.req_id_counter += 1
        return self.next_valid_order_id + self.req_id_counter

    def start_scanner(self):
        print("Starting scanner...")
        # Definieren Sie die Scanner-Subscription. Hier ein Beispiel für "Top Most Active US Stocks"
        # Sie können die Parameter an Ihre Bedürfnisse anpassen.
        # Eine vollständige Liste der Parameter finden Sie in der IB API Dokumentation:
        # https://interactivebrokers.github.io/tws-api/scanner.html
        subscription = ScannerSubscription()
        subscription.numberOfRows = 100  # Wie viele Ergebnisse wollen Sie?
        subscription.whatToShow = "STK"  # Aktien
        subscription.instrument = "STK"  # Aktien
        subscription.locationCode = "STK.US.MAJOR" # US Major Exchanges
        subscription.scanCode = "TOP_PERC_GAIN" # "MOST_ACTIVE", "TOP_PERC_GAIN", "TOP_PERC_LOSE", etc.
        # subscription.filter = [] # Optionale Filter, z.B. für Mindestvolumen, Preis etc.

        scanner_req_id = self.get_next_req_id()
        self.scanner_results[scanner_req_id] = [] # Initialisiere Liste für diese Anfrage
        self.reqScannerSubscription(scanner_req_id, subscription, [], [])
        print(f"Requested scanner subscription with ReqId: {scanner_req_id}")

    def request_historical_data(self, contract: Contract, endDateTime: str, durationStr: str,
                                barSizeSetting: str, whatToShow: str, useRTH: int,
                                formatDate: int, keepUpToDate: bool):
        req_id = self.get_next_req_id()
        self.historical_data_queue[req_id] = []
        self.reqHistoricalData(req_id, contract, endDateTime, durationStr,
                               barSizeSetting, whatToShow, useRTH, formatDate, keepUpToDate, [])
        return req_id

    def request_market_data(self, contract: Contract):
        req_id = self.get_next_req_id()
        # FIELD_VOLUME (100) ist das kumulierte Volumen für den aktuellen Tag
        self.reqMktData(req_id, contract, "100", False, False, [])
        return req_id

    def run_scanner_loop(self):
        while not self.isConnected():
            print("Waiting for connection...")
            time.sleep(1)

        print("Connection established. Starting scanner loop.")
        last_scanner_run_time = 0

        while self.isConnected():
            current_time = time.time()

            # Scanner alle SCANNER_DELAY_SECONDS laufen lassen
            if current_time - last_scanner_run_time > SCANNER_DELAY_SECONDS:
                print("\n--- Running Scanner ---")
                self.scanner_results = {} # Reset scanner results
                self.start_scanner()
                # Warten, bis Scanner-Ergebnisse da sind
                time.sleep(5) # Gib der API etwas Zeit, um die Ergebnisse zu senden
                last_scanner_run_time = current_time

                # Verarbeite die Scanner-Ergebnisse
                for req_id, contracts in self.scanner_results.items():
                    if not contracts:
                        print(f"No scanner results for ReqId {req_id}.")
                        continue

                    print(f"Processing {len(contracts)} contracts from scanner ReqId {req_id}...")
                    for contract in contracts:
                        # Überspringe Nicht-Aktien oder Duplikate (wenn mehrere Scanner laufen)
                        if contract.secType != "STK":
                            continue

                        print(f"Analyzing {contract.symbol} on {contract.exchange}")

                        # 1. Historische Daten abrufen für Durchschnittsvolumen
                        end_date = datetime.now()
                        start_date = end_date - timedelta(days=AVG_VOLUME_DAYS * 1.5) # Nehmen Sie etwas mehr, um sicherzustellen, dass Sie 20 Handelstage haben
                        end_date_str = end_date.strftime("%Y%m%d %H:%M:%S")

                        hist_req_id = self.request_historical_data(
                            contract,
                            end_date_str,
                            f"{AVG_VOLUME_DAYS} D",  # Dauer der Daten (z.B. 20 Tage)
                            "1 day",                # Bar-Größe (Tagesbalken)
                            "TRADES",               # Was soll angezeigt werden (Volumen)
                            1,                      # Nur reguläre Handelszeiten
                            1,                      # Datum im Format YYYYMMDD HH:MM:SS
                            False                   # Nicht "keepUpToDate" für historische Daten
                        )

                        # Warten, bis historische Daten für diesen Ticker empfangen wurden
                        # Dies ist ein kritischer Punkt für Ratenbegrenzung.
                        # Sie müssen hier möglicherweise eine intelligentere Warteschlange
                        # und Verarbeitung implementieren. Für dieses Beispiel einfach warten.
                        max_wait_time = 30 # Sekunden
                        start_wait = time.time()
                        while hist_req_id not in self.historical_data_queue or \
                              not self.historical_data_queue[hist_req_id]:
                            time.sleep(DATA_FETCH_DELAY_SECONDS)
                            if time.time() - start_wait > max_wait_time:
                                print(f"Timeout waiting for historical data for {contract.symbol}. Skipping.")
                                break
                        else: # Only executed if the while loop did not break
                            # Berechne durchschnittliches Volumen
                            historical_bars = self.historical_data_queue.pop(hist_req_id, [])
                            if historical_bars:
                                total_volume = sum(bar.volume for bar in historical_bars)
                                avg_volume = total_volume / len(historical_bars) if len(historical_bars) > 0 else 0
                                print(f"  {contract.symbol}: Average {AVG_VOLUME_DAYS}-day volume: {avg_volume:,.0f}")

                                # 2. Echtzeit-Volumen abfragen (kumuliertes Tagesvolumen)
                                mkt_data_req_id = self.request_market_data(contract)
                                time.sleep(DATA_FETCH_DELAY_SECONDS) # Gib der API Zeit

                                current_vol = self.current_volume_data.get(mkt_data_req_id)
                                if current_vol is not None and avg_volume > 0:
                                    if current_vol > (avg_volume * 2): # 100% höher als Durchschnitt
                                        print(f"!!! ALERT !!! {contract.symbol} - Current Volume: {current_vol:,.0f}, Avg Volume: {avg_volume:,.0f}")
                                        print(f"    Volume is {((current_vol / avg_volume) - 1) * 100:.2f}% higher than average.")
                                else:
                                    if current_vol is None:
                                        print(f"  Could not get current volume for {contract.symbol}. (ReqId: {mkt_data_req_id})")
                                    if avg_volume == 0:
                                        print(f"  Average volume is zero for {contract.symbol}. Cannot compare.")
                            else:
                                print(f"  No historical data received for {contract.symbol}.")
                        # Wichtig: Verzögerung zwischen Anfragen, um Ratenbegrenzung zu vermeiden
                        time.sleep(DATA_FETCH_DELAY_SECONDS * 2) # Zusätzliche Verzögerung zwischen Ticker-Analysen

            time.sleep(1) # Kurze Pause im Hauptloop, um CPU-Auslastung zu reduzieren

def main():
    app = IBSecurityScanner()
    app.connect(IB_HOST, IB_PORT, IB_CLIENT_ID)

    # Starte den API-Thread
    import threading
    api_thread = threading.Thread(target=app.run)
    api_thread.start()

    # Starte den Scanner-Loop im Hauptthread, nachdem die Verbindung hergestellt ist
    # und nextValidId aufgerufen wurde.
    # Warten, bis nextValidId vom API-Thread aufgerufen wurde
    while app.next_valid_order_id == -1:
        time.sleep(1)

    try:
        app.run_scanner_loop()
    except KeyboardInterrupt:
        print("Scanner stopped by user.")
    finally:
        app.disconnect()
        print("Disconnected from IB TWS/Gateway.")

if __name__ == "__main__":
    main()
