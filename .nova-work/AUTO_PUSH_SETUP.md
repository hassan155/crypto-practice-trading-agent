# Project rules for NOVA

## Auto-push to GitHub

Every change NOVA makes to this project is pushed to the linked GitHub
repository (`hassan155/crypto-practice-trading-agent`, branch `main`)
automatically, as a direct push with a real commit message describing what
changed, right after NOVA checks the app still runs. NOVA does this on every
change from now on without being asked again.

A standing rule saying the same is also saved in the project's memory (the
Memory panel), and the equivalent is configured in `.nova/settings.json`
(`git.auto_commit` and `git.auto_push` to `true`) wherever NOVA keeps that
file for this project.

## Standing rules that already exist

- The engine's target URL is hard-coded to `https://testnet.binance.vision`
  and must never point at the real-money Binance API.
- API credentials are read from environment variables, never written into
  code, logs or files.
- Only testnet (fake) balances are ever traded.
