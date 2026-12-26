# Telegram Group Balance Bot (BEP20 / BSC)

Group ke members apna BEP20 address link karte hain, bot unka BNB + USDT + USDC
balance dikhata hai, aur linked address par transaction hote hi group me
notification bhejta hai. Sab kuch free public BSC RPC se — koi paid API,
koi API key nahi.

## Commands

| Command | Kya hota hai |
|---|---|
| `/link 0x...` | Apna BEP20 address connect karo (checksum validation ke saath) |
| `/unlink` | Address hatao, tracking band |
| `/balance` | Apna balance |
| Reply karke `/balance` | Jiske message par reply kiya, uska balance |
| `/balance @username` | Us bande ka balance |
| `/housebalance` | Group ke saare linked addresses ka total |

Balance message ke neeche **🧾 Previous Transactions** button hai — dabane par
track ki hui pichhli transactions dikhti hain, Prev/Next pagination ke saath,
aur BscScan ka link bhi.

Do linked members ke beech transfer ho to group me aisa message aayega:

> 🔁 @abc ne **50 USDT** @def ko bheje

## Setup (5 minute)

1. **Token lo:** Telegram par [@BotFather](https://t.me/BotFather) se bot banao,
   token milega. Token kisi ke saath share mat karo, code me kabhi mat likho.
2. **Privacy mode off karo (zaroori):** BotFather ko `/setprivacy` bhejo →
   apna bot chuno → **Disable**. Iske bina bot group me reply wale
   `/balance` commands nahi dekh payega.
3. **Group me add karo** aur bot ko **admin** banao (message bhejne ki
   permission chahiye).
4. **Config:** `.env.example` ki copy `.env` naam se banao aur usme
   `BOT_TOKEN=` ke aage apna token dalo. Chaaho to `GROUP_ID` bhi dal sakte ho.
5. **Chalao:**
   ```bash
   pip install -r requirements.txt
   python bot.py
   ```

## Render par Web Service se chalana

Bot ke andar ek chhota health server hai jo Render ke diye `PORT` par
`GET /health` ka 200 jawab deta hai, isliye **Web Service** select karke bhi
chal jayega — "no open ports detected" wala error nahi aayega.

1. Saari files GitHub repo me dalo (`bot.py`, `bsc.py`, `tracker.py`,
   `store.py`, `requirements.txt`, `render.yaml`, `README.md`).
   `.env` kabhi mat dalna.
2. Render dashboard → **New +** → **Web Service** → apna GitHub repo jodo.
   (Ya **New +** → **Blueprint** chuno, `render.yaml` settings khud bhar dega.)
3. Settings:
   - Runtime: **Python 3**
   - Build Command: `pip install -r requirements.txt`
   - Start Command: `python bot.py`
   - Health Check Path: `/health`
4. **Environment** me variable jodo: `BOT_TOKEN` = BotFather wala token.
5. **Create Web Service / Deploy** dabao. Logs me
   `Health server chal raha hai` aur `Bot chal raha hai…` dikhe to ho gaya.
   Browser me apna Render URL kholo — `{"status": "ok", ...}` dikhega.
6. Bot ko group me add karke admin banao, privacy mode Disable rakho
   (upar Setup wala step 2), phir `/link` → `/balance` test karo.

> ⚠️ **Free plan ki sachhai:** Render free web service **15 minute bina
> traffic ke so jata hai** — bot tab band rahega, commands aur transaction
> notifications miss hongi, aur pehla command jagane me ~1 minute lega.
> [UptimeRobot](https://uptimerobot.com) jaisi free ping service se har
> 10 minute me apne Render URL ke `/health` ko ping karwa do to jaga
> rahega — lekin free plan me **750 ghante/mahina** ki limit hai, ek bot
> 24x7 chalane me lagbhag utne hi ghante lagte hain, isliye ek hi free
> service chalao aur limit par nazar rakho.
>
> Aur ek baat: free tier par disk restart/redeploy par saaf ho sakti hai —
> `bot.db` ud gaya to sabko dobara `/link` karna padega. Pakka data chahiye
> to persistent disk wala paid plan ya VPS lo.

## 24x7 chalana (dusre options)

Bot polling mode me chalta hai, isliye kahin bhi chal jayega jahan Python chal
sake aur internet ho:

- **VPS (sabse sahi):** chhota sa VPS lo, `screen`/`tmux` ya systemd service
  me `python bot.py` chalao. `bot.db` file wahi rahegi to data safe rahega.
- **Render Background Worker / Railway:** background worker banao, start
  command `python bot.py`, environment variable me `BOT_TOKEN` dalo.
  Worker kabhi sota nahi, lekin paid hai. Persistent disk/volume wala plan
  lo, warna restart par `bot.db` ud sakta hai aur sabko dobara `/link`
  karna padega.

## Kaise kaam karta hai

- **Balance:** public BSC RPC (`bsc-dataseed.binance.org` wagera, ek fail ho
  to dusra apne aap try hota hai) se `eth_getBalance` + USDT/USDC
  `balanceOf`.
- **Tracking:** har ~4 second me naye blocks check hote hain — native BNB
  aur USDT/USDC ke direct wallet transfers block ke andar se padhe jate
  hain (public RPC par `eth_getLogs` busy token par "limit exceeded" deta
  hai, isliye logs sirf best-effort extra hain, linked addresses par
  filter karke). Failed (reverted) transaction announce nahi hoti.
  Last processed block database me save rehta hai, restart par wahi se aage
  badhta hai aur purani transaction dobara announce nahi hoti.
- **Data:** SQLite (`bot.db`) — linked users, track ki hui transactions.
- **Previous Transactions** me tracking shuru hone ke *baad* ki transactions
  dikhti hain; usse purani history ke liye BscScan button diya hai.

## Dhyaan dene wali baatein

- Bot sirf **address** mangta hai — private key / seed phrase kabhi nahi.
  Jo bot ye mange, wo fraud hai.
- Contract ke andar hue internal transfers (jaise swap/router se aaya
  paisa) kabhi-kabhi miss ho sakte hain, kyunki public RPC ke log limits
  sakht hain. Normal wallet-to-wallet BNB aur direct USDT/USDC bhejna
  pakda jayega — group members ke aapas ke transfers yahi hote hain.
- Ek address ek hi member se link ho sakta hai.

## Tests

```bash
python -m unittest discover -s tests -v
```

Address validation, amount formatting, linked-to-linked notification,
RPC fallback, duplicate-notification protection aur health server
(`/health` par 200) — sab mock RPC / localhost ke saath test hota hai,
bahar ka network nahi chahiye.
