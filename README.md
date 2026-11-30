# apoHouze 💊

apoHouze — home medicine app — multi-country PWA with Docker support.

## Quick start

1. Download `docker-compose.yml`
2. Set your country code in `COUNTRY:` (see list below)
3. Run `docker compose up -d`
4. Look up the **setup code** in the container log (Synology: Container Manager → apohouze → Log)
5. Open `http://your-server:3525`, create your account with that code and set up two-step verification

No username or password is stored in the compose file.

## First use: account + two-step verification

1. On first start the app prints a one-time **setup code** in the log. Only someone who can read the log can create the account.
2. You choose a username and a password (min. 10 characters; stored as a bcrypt hash).
3. You must then scan a QR code with an authenticator app (Google Authenticator, Aegis, Authy, 1Password, …) and confirm with a 6-digit code. The app is unusable until this is done.
4. You receive 8 one-time **recovery codes**. Store them safely (they are shown once).
5. From then on every login needs password + code. A recovery code can replace the app code once.

Locked out (lost phone and recovery codes)? Add `RESET_ACCOUNT: "true"` to the compose file, restart once, read the new setup code in the log, set up again, and **remove the variable again**. Your inventory is kept.

## Adding medicines with the phone camera

Tap the round **scan** button in the bottom bar (or the *Scan* shortcut on the home-screen icon) and point the camera at the code on the box.

- **EU medicine packs** carry a GS1 DataMatrix with the product code (GTIN), **expiry date**, batch and serial number. The expiry date and batch are filled in for you.
- **Older packs** only have a normal barcode (EAN / Code 39). That gives the pack code but no expiry date, so you type the date from the box.
- **The first time** a pack is scanned you fill in the name once (autocomplete helps; or let the app read it, see *Reading the name from a photo*). apoHouze remembers the code, name, form and pack size, so the next box of the same medicine is recognised and prefilled. EAN-13 and DataMatrix codes of the same pack share one entry.
- **Save & scan next** keeps you in the scanner to add a whole shelf quickly.

Browsers only allow the **live camera over HTTPS** (or `localhost`). Over plain `http://nas:3525` the scanner shows *Take photo* instead: it opens the phone's own camera app and reads the code from the picture, which works on any connection. For the live view, put apoHouze behind an HTTPS reverse proxy and set `TRUST_PROXY=1`.

> **Behind Cloudflare or another CDN:** do not cache this app. A cached `sw.js`, `scan.js` or `index.html` keeps phones on an old version after an update. In Cloudflare add a Cache Rule (hostname equals your apoHouze domain, action *Bypass cache*) and purge the cache after changing it. To check which version a phone gets, open `https://your-domain/sw.js` and read the `apohouze-vN` number.

Scanning uses the browser's built-in barcode detector where available (Chrome on Android) and the bundled ZXing library elsewhere (iPhone Safari). By default nothing is sent to an external service: images stay on the phone and only the decoded code reaches your server.

### Reading the name from a photo (optional)

A medicine code contains no name, so a new pack normally needs the name typed once. If you set `GEMINI_API_KEY`, a **new** pack gets a second step after the code scan: a photo of the front of the box. The name, strength, form and pack size are read by Google Gemini and put in the form. You always check and save it yourself; known packs skip this step.

**With a key, a scan starts with a photo of the box** (the name is read), followed by the optional second step *Scan the code* for the expiry date and lot number. For a medicine that is already known you can skip the photo and tap *Scan the code* straight away; the remembered name is used. Without a key the scanner opens directly, as before.

**Boxes without a DataMatrix or barcode** work through the photo step: take a photo of the front for the name, and one of the side or back. Gemini reads the name from the front and the printed `PC:` product code, `Lot:` and `EXP:` from the side or back; take one photo per side until name and expiry date are found, or continue with what was read. The `PC` number is the same GTIN as the DataMatrix, so the pack is remembered under it and a later box of the same medicine needs only one photo of the side.

- Get a key in [Google AI Studio](https://aistudio.google.com/). The key stays on your server and is never sent to the browser.
- `GEMINI_MODEL` defaults to `gemini-3.5-flash-lite`: fast and cheap, and enough to read a box. If names or strengths are misread, try `gemini-3.6-flash`. `gemini-3.8-flash` also works but can be too slow (HTTP 504).
- `GEMINI_THINKING` (default `low`) sets how long the model thinks; `minimal` is faster still on lite models.
- If the step fails, the message ends with the reason (`HTTP 504`, `HTTP 400`, ...); details are in `docker logs`, on lines starting with `Gemini`.
- **Privacy:** the front photo (downsized) is sent to Google. Check the data-use terms that apply to your key (free tier vs. paid) before enabling this. Without a key, nothing leaves your server.
- Limited to 30 lookups per 10 minutes per IP.

## Supported countries

### West-Europa

| Code | Country | Medicine registry source |
|------|---------|--------------------------|
| `BE` | 🇧🇪 Belgium | FAMHP / afmps.be |
| `NL` | 🇳🇱 Netherlands | CBG / geneesmiddeleninformatiebank.nl |
| `DE` | 🇩🇪 Germany | BfArM / gelbe-liste.de |
| `FR` | 🇫🇷 France | ANSM / medicaments.gouv.fr |
| `ES` | 🇪🇸 Spain | AEMPS / cima.aemps.es |
| `IT` | 🇮🇹 Italy | AIFA / farmaci.agenziafarmaco.it |
| `CH` | 🇨🇭 Switzerland | Swissmedic / swissmedicinfo.ch |
| `AT` | 🇦🇹 Austria | BASG / ages.at |
| `LU` | 🇱🇺 Luxembourg | Ministère Santé / sante.public.lu |

### Noord-Europa

| Code | Country | Medicine registry source |
|------|---------|--------------------------|
| `GB` | 🇬🇧 United Kingdom | MHRA / bnf.nice.org.uk |
| `IE` | 🇮🇪 Ireland | HPRA / hpra.ie |
| `DK` | 🇩🇰 Denmark | DKMA / produktresume.dk |
| `NO` | 🇳🇴 Norway | NoMA / felleskatalogen.no |
| `FI` | 🇫🇮 Finland | Fimea / laakeinfo.fi |
| `SE` | 🇸🇪 Sweden | MPA / fass.se |

### Oost-Europa

| Code | Country | Medicine registry source |
|------|---------|--------------------------|
| `PL` | 🇵🇱 Poland | URPL / rejestry.ezdrowie.gov.pl |
| `CZ` | 🇨🇿 Czech Republic | SÚKL / opendata.sukl.cz |
| `SK` | 🇸🇰 Slovakia | ŠÚKL / sukl.sk |
| `HU` | 🇭🇺 Hungary | OGYÉI / ogyei.gov.hu |
| `RO` | 🇷🇴 Romania | ANMDMR / anm.ro |
| `HR` | 🇭🇷 Croatia | HALMED / halmed.hr |
| `SI` | 🇸🇮 Slovenia | JAZMP / jazmp.si |
| `GR` | 🇬🇷 Greece | EOF / eof.gr |
| `PT` | 🇵🇹 Portugal | INFARMED / infarmed.pt |

### Noord-Amerika

| Code | Country | Medicine registry source |
|------|---------|--------------------------|
| `US` | 🇺🇸 United States | FDA NDC / open.fda.gov |
| `CA` | 🇨🇦 Canada | Health Canada DPD |

Each database contains medicines sourced from the official national registry, supplemented with EMA (European Medicines Agency) centrally authorised products. If an unknown country code is set, the app falls back to `BE`.

## Project structure

```
apohouze/
├── server.js                        # Express API (auth, validation, SQLite sessions)
├── lib/
│   └── totp.js                      # TOTP (RFC 6238), no dependencies
├── db/
│   └── database.js                  # SQLite + country loader (reads data/countries/*.js)
├── data/
│   └── countries/
│       ├── be.js                    # Belgium
│       ├── nl.js, de.js, fr.js ...  # West-Europa
│       ├── gb.js, ie.js, dk.js ...  # Noord-Europa
│       ├── cz.js, sk.js, hu.js ...  # Oost-Europa
│       ├── ro.js, hr.js, si.js ...  # Oost-Europa
│       ├── gr.js, lu.js             # Oost-Europa / West-Europa
│       └── us.js, ca.js             # Noord-Amerika
├── public/
│   ├── index.html                   # PWA frontend
│   ├── scan.js                      # Barcode / GS1 DataMatrix scanner
│   ├── manifest.json
│   └── sw.js
├── fetch_eu_medicines.py            # Fetcher: AT CH DK ES FI IE NO PL PT SE
├── fetch_new_eu_medicines.py        # Fetcher: CZ SK HR SI HU RO GR LU
├── fetch_de_medicines.py            # Fetcher: DE
├── fetch_gb_medicines.py            # Fetcher: GB
├── fetch_fr_medicines.py            # Fetcher: FR
├── fetch_it_medicines.py            # Fetcher: IT
├── fetch_us_medicines.py            # Fetcher: US
├── fetch_ca_medicines.py            # Fetcher: CA
├── update.js                        # Central updater (Node.js)
├── Dockerfile
├── docker-compose.yml
└── package.json
```

## Updating the medicine database

Run locally or via GitHub Actions:

```bash
# Eén land updaten
node update.js be

# Meerdere landen tegelijk
node update.js cz sk hr si hu ro gr lu

# Alle landen
node update.js be nl de gb fr it us ca at ch dk es fi ie no pl pt se cz sk hr si hu ro gr lu

# Dry-run (geen bestanden gewijzigd)
node update.js cz --dry-run
```

The updater fetches data from the official source, deduplicates by name, and appends new entries to the country file. It only adds: existing entries are never changed or removed.

- **Failures are visible.** A source that cannot be read is recorded as `failed` (with the reason) in `data/last-update.json` and in the job summary of the GitHub Actions run, instead of looking like "+0 new". If the primary sources (BE or NL) fail, the run is marked as failed so GitHub e-mails you; data of the other countries is still committed.
- **Uncategorised rows land in "Other".** Rows without a usable ATC code (and no keyword match) used to be dropped; they are now added with the category *Other* (*Overig*), so e.g. homeopathics and OTC products can still be found. Hospital-only products stay out: radiopharmaceuticals and diagnostics (ATC V09, V10, V04), and codes that are not ATC (GB delivers BNF numbers). The log says how many have no ATC code and which ATC groups are missing from the map.
- **Manual additions** go in `data/additions.json` (key `medicines`: `name`, `generic`, `category`, `form`, `rx`, optional `countries`). The weekly update adds them to the given country (or to all), skipping names that exist.
- **Sources differ per country.** BE, NL, DE, GB, FR, IT, US and CA have a national or large register. For AT, CH, DK, ES, FI, IE, NO, PL, PT, SE and the smaller EU countries the national sources are not reachable, so those lists consist of the base list plus the EMA (centrally authorised) medicines.
- **Safe writing.** CSV files are parsed with quote handling, and a country file is only written if it still loads with the expected number of entries.
- Tests for the parser and updater: `npm test`.

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `RESET_ACCOUNT` | — | `true` removes the account + 2FA on start so you can set them up again (remove afterwards) |
| `SESSION_SECRET` | random | If empty/default, a random secret is generated once and stored in the database |
| `DB_PATH` | `/data/apohouze.db` | Path to the SQLite database |
| `PORT` | `3000` | Internal port |
| `COUNTRY` | `BE` | Country code (see table above); unknown codes fall back to `BE` |
| `TRUST_PROXY` | — | Set to `1` when running behind an HTTPS reverse proxy |
| `COOKIE_SECURE` | `auto` | `true` / `false` to force the session cookie flag |
| `GEMINI_API_KEY` | — | Enables reading the name from a photo of the box front (optional, see above) |
| `GEMINI_MODEL` | `gemini-3.5-flash-lite` | Gemini model used for that |
| `GEMINI_THINKING` | `low` | Thinking level (`minimal` only on models that support it). Lower is faster |
| `TZ` | `Europe/Brussels` | Time zone used for "expires within 30 days" calculations |

## Security notes

- Sessions are stored in SQLite, so you stay logged in across container restarts.
- Account is created in the app (setup code from the log); two-step verification (TOTP, RFC 6238) is mandatory. Codes can't be replayed, and 5 wrong codes end the login attempt.
- Login is rate limited (10 failed attempts per 15 minutes per IP) and uses constant-time comparison.
- Session cookies are `HttpOnly` and `SameSite=Lax`; the cookie is `Secure` automatically over HTTPS (set `TRUST_PROXY=1` behind a proxy).
- The container runs as an unprivileged user. If your data folder was created by an older version (as root), run once: `chown -R 1026:100 /volume1/docker/apohouze` (adjust to your UID:GID) or set `user: "0:0"` in the compose file.
- Health endpoint for monitoring: `GET /healthz`.

## Upgrading from v2.0 / v2.1

`APP_USERNAME`, `APP_PASSWORD` and `APP_PASSWORD_HASH` are no longer used — remove them from the compose file. After the update the app asks you to create an account (setup code in the log) and enrol two-step verification; existing sessions are signed out. Nothing else to migrate: the database is upgraded automatically on first start. The medicine list is re-imported once (a new accent-insensitive search column is added). Your inventory is untouched. After updating, hard-refresh once so the new service worker takes over.

## CI/CD

- **Update Medicines Data** runs every Sunday (tests first, 60 minute limit), commits refreshed country files and then triggers
- **Build & Push Docker Image**, which publishes `ghcr.io/bigbuud/apohouze:latest`. (Previously the data commit never rebuilt the image.)

## License

MIT
