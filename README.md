# Zal Contabo Checker

A fast, clean Contabo account checker built on the official Keycloak OAuth2 flow.

- **Author:** [ProfessorZal](https://t.me/Professorzal)
- **Channel:** [profrdpshop](https://t.me/profrdpshop)

---

## Features

- **Keycloak OAuth2 login** — real `auth.contabo.com` flow, not a half-baked probe
- **curl_cffi** — browser TLS fingerprint (`chrome136`), real headers
- **Proxy support** — test, rotate, penalize on rate-limit
- **Rate-limit handling** — exponential backoff, requeue, cooldown
- **Multi-threaded** — configurable threads
- **Auto-save hits** — `contabo_hits.txt` with email + password
- **Black & white UI** — progress bar, live stats, clean summary

---

## Requirements

- Python 3.8+
- `curl_cffi`
- `beautifulsoup4`

---

## Install

```bash
pip install -r requirements.txt