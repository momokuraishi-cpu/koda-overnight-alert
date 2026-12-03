"""Throwaway: can a GitHub Actions runner reach the TradingView chart socket?

This is the single question that decides whether the cloud backup detector is
possible at all. Residential IPs get away with the unauthenticated socket;
datacenter ranges sometimes do not. Measure, do not assume.
"""
import json, re, random, string, sys, time

def tv_history(tf="5", bars=50, symbol="FOREXCOM:SPX500", timeout=40):
    import websocket as _ws
    out, err = [], []
    cs = "cs_" + "".join(random.choices(string.ascii_lowercase + string.digits, k=12))
    def on_open(ws):
        def send(m, p):
            msg = json.dumps({"m": m, "p": p}); ws.send(f"~m~{len(msg)}~m~{msg}")
        send("set_auth_token", ["unauthorized_user_token"])
        send("chart_create_session", [cs, ""])
        send("resolve_symbol", [cs, "sds_sym_1",
                                '={"symbol":"%s","adjustment":"splits"}' % symbol])
        send("create_series", [cs, "sds_1", "s1", "sds_sym_1", tf, bars, ""])
    def on_message(ws, message):
        for pkt in re.findall(r"~m~\d+~m~(.+?)(?=~m~\d+~m~|$)", message, re.DOTALL):
            if pkt.startswith("~h~"):
                ws.send(f"~m~{len(pkt)}~m~{pkt}"); continue
            try: d = json.loads(pkt)
            except Exception: continue
            m = d.get("m")
            if m in ("critical_error", "protocol_error", "series_error", "symbol_error"):
                err.append(d); ws.close()
            elif m in ("timescale_update", "du"):
                for v in d["p"][1:]:
                    if not isinstance(v, dict): continue
                    for k in v:
                        if isinstance(v[k], dict) and "s" in v[k]:
                            for b in v[k]["s"]:
                                a = b["v"]
                                out.append({"t": int(a[0]), "o": a[1], "h": a[2],
                                            "l": a[3], "c": a[4]})
            elif m == "series_completed":
                ws.close()
    def on_error(ws, e): err.append(str(e)); ws.close()
    ws = _ws.WebSocketApp(
        "wss://data.tradingview.com/socket.io/websocket?from=chart%2F&type=chart",
        header={"Origin": "https://www.tradingview.com"},
        on_open=on_open, on_message=on_message, on_error=on_error)
    import threading
    t = threading.Thread(target=ws.run_forever, daemon=True); t.start()
    t.join(timeout)
    try: ws.close()
    except Exception: pass
    if err: print("ERRORS:", err[:2], file=sys.stderr)
    seen = {b["t"]: b for b in out}
    return [seen[k] for k in sorted(seen)]

print("--- egress IP")
import urllib.request
try:
    ip = urllib.request.urlopen("https://api.ipify.org", timeout=15).read().decode()
    print("runner IP:", ip)
except Exception as e:
    print("ip lookup failed:", e)

print("\n--- DNS + TLS to data.tradingview.com")
import socket, ssl
try:
    addrs = sorted({a[4][0] for a in socket.getaddrinfo("data.tradingview.com", 443)})
    print("resolves to:", addrs)
    t0 = time.time()
    with socket.create_connection(("data.tradingview.com", 443), timeout=15) as s:
        with ssl.create_default_context().wrap_socket(s, server_hostname="data.tradingview.com") as ss:
            print(f"TLS handshake OK in {time.time()-t0:.2f}s, cn={dict(x[0] for x in ss.getpeercert()['subject']).get('commonName')}")
except Exception as e:
    print("FAILED:", type(e).__name__, e); sys.exit(1)

print("\n--- websocket: pull 50 x 5m SPX500 bars")
t0 = time.time()
bars = tv_history()
print(f"got {len(bars)} bars in {time.time()-t0:.1f}s")
if not bars:
    print("VERDICT: BLOCKED — the runner cannot pull bars. Cloud backup is not viable on this feed.")
    sys.exit(1)
newest = bars[-1]
age_min = (time.time() - newest["t"]) / 60
print(f"newest bar open {time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(newest['t']))} UTC "
      f"({age_min:.1f} min old), close {newest['c']}")
print(f"range across {len(bars)} bars: {min(b['l'] for b in bars)} - {max(b['h'] for b in bars)}")
if age_min > 30:
    print("VERDICT: REACHABLE BUT STALE — data arrives but is too old to detect on.")
    sys.exit(1)
print("VERDICT: WORKS — a GitHub runner can see live SPX bars. Cloud backup is viable.")
