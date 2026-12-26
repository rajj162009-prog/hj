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

## 24x7 chalana

Bot polling mode me chalta hai, isliye kahin bhi chal jayega jahan Python chal
sake aur internet ho:

- **VPS (sabse sahi):** chhota sa VPS lo, `screen`/`tmux` ya systemd service
  me `python bot.py` chalao. `bot.db` file wahi rahegi to data safe rahega.
- **Render / Railway:** background worker banao, start command `python bot.py`,
  environment variable me `BOT_TOKEN` dalo. Dhyaan do: free tier par disk
  restart par saaf ho sakti hai — `bot.db` ud gaya to sabko dobara `/link`
  karna padega. Persistent disk/volume wala plan lo.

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
RPC fallback aur duplicate-notification protection — sab mock RPC ke saath
test hota hai, network nahi chahiye.
