# ARES — Alpha Radar Event Signal for pump.fun

Canonical source repository: https://github.com/AresDVgm/ARES

Experimental local Solana wallet monitoring and evidence review. ARES analyzes public activity and does not sign transactions, trade, hold funds or recommend investments. Funding links are observations, not proof of common ownership, fraud, or safety.

Latest update: [beta preview 4](CHANGELOG.md). This repository provides a plain functional interface, not the hosted product’s visual identity. Closed beta preparation is underway.

## What works

- Manual public wallet watchlists, isolated account data and an invite-only beta dashboard (one active watch per account).
- Direct SOL funding, sequential distribution and accumulation alerts, pump.fun launches, verified same-mint linked purchases and sales; PumpSwap only after a verified migration. Token symbol is parsed from the launch instruction when present and unknown otherwise.
- Durable HTTP RPC checkpoint recovery, exact block signature order, legacy/v0/v1 transaction support, bounded Check Wallet tracing and evidence confidence. English dashboard and theme controls, investigation history, collections, historical recovery, live network activity and compact notifications.
- Optional per-account Telegram alerts through a dedicated shared or account-owned bot: one-time link, private confirmation code, expiry, explicit settings and disconnect. Raw SOL noise and weak/unknown-confidence trades are not sent.
- Payment/entitlement modules are sandbox prototypes, not connected to real payments. The legacy single-account server remains available for local compatibility; this guide uses the beta.

## Launch evidence

In Tokens, select Inspect launch for a recorded mint. The profile shows the creator funding path, a recorded purchase per different linked buyer within five minutes after launch, and observed direct shared funding sources within the preceding hour. It also shows earlier recorded launches by the same creator or by different creators along the verified funding route.

The profile reads only stored evidence for the selected watch. It adds no live network request or alert. Unknown transaction order, missing funding evidence and bounded results are disclosed. It does not establish common ownership, reuse of the same capital, or fraud.

## Local setup

Python 3.10+ and a modern browser. Install the optional stream and bot encryption dependencies from `requirements.txt` before running the full test suite. Run from the repository root. Start in offline mode first; it makes no chain or Telegram requests. The server binds to loopback, not a public interface. Use a fresh data directory. It prints a random local invitation if none is configured.

Linux / macOS:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover
python ares_beta.py --offline --data-dir beta-data
```

Windows PowerShell (Python installed):

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m unittest discover
.\.venv\Scripts\python.exe ares_beta.py --offline --data-dir beta-data
```

Open <http://127.0.0.1:8766>, register using the printed invitation, and review the dashboard. Offline mode has no live signals. Restart without `--offline` for real public monitoring. Configure `ARES_RPC_URL` in the shell with a trusted HTTPS Solana RPC endpoint; the default public endpoint is rate-limited, and an archival/dedicated provider is recommended for recovery. Use `--rpc-interval 1.5` for a conservative starting request interval. Do not commit RPC credentials or paste them into browser code. `.env.example` is documentation only, not loaded automatically. Example for Linux: `export ARES_RPC_URL=https://api.mainnet-beta.solana.com`; PowerShell: `$env:ARES_RPC_URL='https://api.mainnet-beta.solana.com'`.

Optional Telegram: users may connect their own bot in Settings; on Linux configure `ARES_TELEGRAM_MASTER_KEY` with a private Fernet key. For the shared bot, set `ARES_PERSONAL_TELEGRAM_TOKEN` and `ARES_PERSONAL_TELEGRAM_USERNAME` on the server only, then restart without `--offline`. Use a dedicated BotFather bot with no webhook or other polling process. In Settings, generate a one-time link, open the bot in a private chat, and enter its eight-digit code in ARES within ten minutes. Alerts are enabled only after confirmation and filtered by that account; disable or disconnect in Settings. Real delivery depends on Telegram availability; ambiguous results are not retried. The old global Telegram sender is not used by beta.

## Personal connections

In Connections, Personal connections accepts an account-specific HTTP Mainnet RPC (Helius, QuickNode, or Alchemy) and an independent Yellowstone-compatible gRPC stream (PublicNode, Helius LaserStream, or QuickNode). Pause the watch before changing either. ARES verifies HTTP Mainnet genesis and a confirmed slot; for gRPC it requires a confirmed-slot update. Secrets are not returned to the browser. Shared connections remain the default; a configured personal RPC does not silently fall back to the shared credential. The beta caps a personal RPC budget at 1, 2, 4 or 6 requests per second and supports up to 20 personal configurations of each kind per server.

To obtain a free PublicNode token, create an [Allnodes account](https://crypto.allnodes.com/signup), open [PublicNode Tokens](https://crypto.allnodes.com/publicnode), and generate the token. Select PublicNode Yellowstone in Connections, paste the token, and verify. The Mainnet endpoint is filled in. See the [provider instructions](https://solana.publicnode.com/). Paid Helius LaserStream and QuickNode connections require the correct Mainnet endpoint, token and entitled plan. Connection speed does not establish alert latency or coverage.

On Windows the per-account credentials are protected with DPAPI. On Linux, configure a separate persistent Fernet key using the server-only environment variable ARES_CONNECTION_MASTER_KEY. Protect this key with the same permissions as the service credentials; keep it outside version control and back it up privately. If the key is unavailable, existing protected connections fail closed and can be removed or restored. The account-binding check prevents transplanting a ciphertext record to a different account. Providers receive the wallet or transaction queries needed for that user's monitoring.

## Optional dashboard tests

Install Playwright locally (npm install --no-save playwright, then npx playwright install chromium). Run node test_dashboard_workspace.cjs and node test_live_activity_ui.cjs. The browser fixtures use synthetic events and do not send chain or Telegram requests. Set ARES_TEST_CHROME to an existing Chromium executable if needed.

## Limitations

This is an experimental confirmed-commitment observer. Reorgs, RPC provider limits, missing history, unknown transaction versions, heavy traffic and incomplete cluster evidence may delay or prevent events. Historical recovery and exact order within a slot do not establish completeness across all addresses; observed buys are not a guarantee of the first on-chain buy. The bounded wallet trace does not certify safety or attribute ownership. The public release ships empty exclusion registries, rather than redistribute third-party labels. Operators must supply their own lawfully sourced, reviewed labels via `ARES_CEX_LABELS_FILE` and `ARES_SERVICE_LABELS_FILE`. Without labels, exchanges and service addresses are not automatically excluded; cluster accuracy will be reduced. Missing symbol is shown as unknown. Do not rely on ARES for trading, financial decisions, or public accusations.

The local beta is not independently security audited or production hardened. Public deployment requires HTTPS reverse proxy, dedicated RPC, strong invitation, rate limits, credential management, monitoring, privacy controls, backups and restoration tests. See [SECURITY.md](SECURITY.md). Optional shared transaction streaming is supported alongside HTTP recovery; configure the server-side stream credential (`ARES_PUBLICNODE_GRPC_TOKEN`). Do not distribute that credential. The default local observer can run without streaming. No live credentials, runtime data, or session tokens are shipped.

## License and attribution

ARES source code is licensed under GNU AGPL version 3 only (`AGPL-3.0-only`; see [LICENSE](LICENSE), https://www.gnu.org/licenses/agpl-3.0.html). This distribution contains no hosted-site artwork, animation, or embedded fonts. Operators modifying ARES who allow users to interact with it remotely must prominently offer those users access to the Corresponding Source for the running version at no charge (AGPL section 13). The interface links to the canonical repository above. Before deploying a network-accessible version, confirm that the link offers the Corresponding Source of the exact running version at no charge. Operators of modified deployments must replace all Source links in `web.html` with the repository or archive for their own corresponding running source; the upstream link alone is not sufficient. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md). Public chain fixture facts are not a license grant over third-party branding or creative metadata.
