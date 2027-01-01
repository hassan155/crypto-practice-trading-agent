# Project rules for NOVA

## Auto-push to GitHub

Every change NOVA makes to this project is pushed to the linked GitHub
repository (`hassan155/crypto-practice-trading-agent`, branch `main`)
automatically, as a direct push with a real commit message describing what
changed, right after NOVA checks the app still runs. NOVA does this on every
change from now on without being asked again.

This is carried by a standing rule in the project's memory (the Memory
panel), which NOVA follows on every change to this project.

## Standing rules that already exist

- The engine's target URL is hard-coded to `https://testnet.binance.vision`
  and must never point at the real-money Binance API.
- API credentials are read from environment variables, never written into
  code, logs or files.
- Only testnet (fake) balances are ever traded.
