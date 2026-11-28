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
