import asyncio


def test_wallet_list_skips_stream_node_and_backs_off_on_429(monkeypatch):
    """2026-11-28: the wallet list hammered api.mainnet-beta (429 every 3 s) and the node then refused the
    bot's RPC-logs stream; it now leaves that node to the stream and skips a 429 host for a while."""
    from src.observability import exec_history as EH
    from src.execution import tx_route, wallet_tokens
    EH._WL_COOL.clear(); EH._WL_BACKOFF.clear()
    asked = []

    def post(url, payload, timeout):
        asked.append(url)
        return (429, "") if "publicnode" in url else (200, '{"result": [{"signature": "s"}]}')
    monkeypatch.setattr(tx_route, "rpc_post", post)

    async def eps():
        return ["https://api.mainnet-beta.solana.com", "https://solana-rpc.publicnode.com"]
    monkeypatch.setattr(EH, "_rpc_endpoints", eps)
    monkeypatch.setattr(wallet_tokens, "primary_url", lambda: "https://paid.example/key")
    out = asyncio.run(EH.list_wallet_signatures("PK", 5))
    assert out and "api.mainnet-beta.solana.com" not in " ".join(asked)
    assert EH._wl_cooling("solana-rpc.publicnode.com")
    asked.clear()
    asyncio.run(EH.list_wallet_signatures("PK", 5))
    assert not [u for u in asked if "publicnode" in u]          # cooling: not asked again


def test_stream_switches_free_node_on_429_and_wallet_list_follows(monkeypatch):
    """2026-12-06: api.mainnet-beta refused the logs stream (429) for the whole run, every Candles feed was FALLBACK.
    The stream moves to the next free node; the wallet list then keeps off that node instead."""
    from src.data import caller_stream as CS
    from src.observability import exec_history as EH
    from src.execution import tx_route, wallet_tokens
    st = CS.CallerStream.__new__(CS.CallerStream)
    st._paid_fails = 0
    tried = []

    async def run_url(url):
        tried.append(url)
        if "mainnet-beta" in url:
            raise Exception("server rejected WebSocket connection: HTTP 429")
    st._run_rpc_url = run_url
    CS._WSS_FAIL_AT.clear()
    try:
        asyncio.run(st._run_rpc())
    except Exception as e:
        assert "[switched node]" in str(e)
    asyncio.run(st._run_rpc())
    assert tried == ["wss://api.mainnet-beta.solana.com", "wss://solana-rpc.publicnode.com"]
    assert CS.stream_host() == "solana-rpc.publicnode.com"
    EH._WL_COOL.clear(); EH._WL_BACKOFF.clear()
    asked = []
    monkeypatch.setattr(tx_route, "rpc_post", lambda u, p, t: (asked.append(u), (200, '{"result": [{"signature": "s"}]}'))[1])

    async def eps():
        return ["https://api.mainnet-beta.solana.com", "https://solana-rpc.publicnode.com"]
    monkeypatch.setattr(EH, "_rpc_endpoints", eps)
    monkeypatch.setattr(wallet_tokens, "primary_url", lambda: "https://paid.example/key")
    asyncio.run(EH.list_wallet_signatures("PK", 5))
    assert asked and not [u for u in asked if "publicnode" in u]
    CS.STREAM_HOST[0] = "api.mainnet-beta.solana.com"
