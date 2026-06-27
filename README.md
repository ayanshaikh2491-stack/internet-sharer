# Internet Sharer 🌐

Kisi bhi **internet ko share karo** kisi aur ke saath — kahi se bhi, kabhi bhi!

## Kaise Kaam Karta Hai

```
Consumer App (SOCKS5 Proxy)
        ↕ WebSocket
[ RELAY SERVER ]  (Cloud par)
        ↕ WebSocket
Donor App (Internet share karne wala)
        ↕ TCP
   🌍 Internet
```

- **Donor**: Apna internet share karo — app chalao, aur log tumhara internet use kar sakte hain
- **Consumer**: Kisi aur ka internet use karo — SOCKS5 proxy set karo browser mein
- **Relay Server**: Donor aur Consumer ko jodta hai (public server)

---

## 🚀 Setup & Deploy

### 1️⃣ Relay Server Deploy karo (FREE — Render)

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/YOUR_USERNAME/internet-sharer)

Ya manually:

1. **Render** par jaao → New Web Service
2. GitHub repo connect karo (ya upload karo files)
3. Settings:
   - **Runtime**: Python
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `python relay_server.py`
4. **Deploy** karo
5. Milta hai URL kuch aisa: `wss://your-app.onrender.com`

> ⚠️ Free tier par server 15 min inactivity mein so jata hai. Uthane ke liye koi bhi connect kare.
> Production ke liye **Starter** ya **Pro** plan use karo ($7/month se shuru).

### 2️⃣ Donor Client (Internet dene wala)

Jis machine ka internet share karna hai, wahan run karo:

```bash
# 1. Install
pip install websockets

# 2. Relay URL set karo
export RELAY_URL="wss://your-app.onrender.com"   # Linux/Mac
# ya
set RELAY_URL=wss://your-app.onrender.com          # Windows CMD
# ya
$env:RELAY_URL="wss://your-app.onrender.com"        # Windows PowerShell

# 3. Run
python donor_client.py
```

Donoar client automatically relay se connect hoga. Output:
```
╔══════════════════════════════════════╗
║     Internet Sharer - DONOR          ║
╚══════════════════════════════════════╝
✅ Registered as donor! ID: a1b2c3d4
   Waiting for connection requests...
```

**Optional** — naam do apne connection ko:
```bash
export DONOR_NAME="Mera Office WiFi"
```

### 3️⃣ Consumer Client (Internet lene wala)

Jis machine par internet chahiye, wahan run karo:

```bash
# 1. Install
pip install websockets

# 2. Relay URL set karo
export RELAY_URL="wss://your-app.onrender.com"   # Linux/Mac
# ya Windows par set karo

# 3. Run
python consumer_client.py
```

Consumer client puchhega ki kaunse donor se connect karna hai:
```
📡 Available Donors:
  1. Donor-a1b2c3d4
Select donor (1-1): 1
```

Phir yeh local **SOCKS5 proxy** chalayega:
```
🚀 SOCKS5 proxy running on 127.0.0.1:1080
```

### 4️⃣ Browser Configure Karo

Apne browser mein **SOCKS5 proxy** set karo:

| Setting | Value |
|---------|-------|
| Proxy Type | SOCKS5 |
| Host | `127.0.0.1` |
| Port | `1080` |
| DNS | Remote |

**Chrome/Firefox**:
- Chrome: Settings → System → Open proxy settings → SOCKS5
- Firefox: Settings → Network Settings → Manual proxy → SOCKS5 Host: `127.0.0.1`, Port: `1080`

> 💡 **Proxy switch karna**: Browser extension jaise "FoxyProxy" ya "SwitchyOmega" use karo for easy toggle.

---

## ⚙️ Advanced

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `RELAY_URL` | `ws://localhost:8765` | Relay server URL |
| `SOCKS_HOST` | `127.0.0.1` | SOCKS5 bind host |
| `SOCKS_PORT` | `1080` | SOCKS5 bind port |
| `DONOR_NAME` | - | Donor ka display name |
| `DONOR_ID` | - | Direct donor ID (skip selection) |
| `HOST` | `0.0.0.0` | Relay server bind host |
| `PORT` | `8765` | Relay server bind port |

### Docker

```bash
# Relay server
docker run -e PORT=8765 -p 8765:8765 python:3.11 bash -c "pip install websockets && python relay_server.py"
```

---

## 🏗 Architecture

```
┌──────────────┐     WebSocket      ┌──────────────┐     WebSocket     ┌──────────────┐
│   Consumer   │ ◄──────────────►   │    Relay     │ ◄──────────────►  │    Donor     │
│  (SOCKS5)    │                    │   Server     │                   │  (TCP Proxy) │
└──────┬───────┘                    └──────────────┘                   └──────┬───────┘
       │                                                                      │
       │ SOCKS5                                                               │ TCP
       ▼                                                                      ▼
  Local Browser                                                          🌍 Internet
  (Chrome/Firefox)                                                   (Donor ka internet)
```

---

## 🧪 Local Testing

Bina deploy kiye local test karo:

```bash
# Terminal 1: Relay server
python relay_server.py

# Terminal 2: Donor
python donor_client.py

# Terminal 3: Consumer
python consumer_client.py
```

Ya auto-test:
```bash
python test_flow.py
```

---

## 📝 License

MIT — bina kisi guarantee ke. Production mein use karne se pehle ache se test karo.

---

## ❓ FAQ

**Q: Yeh VPN ki tarah kaam karta hai?**  
A: Ha, basically yeh ek **SOCKS5 proxy tunnel** hai. Sirf TCP traffic handle karta hai (websites, apps).

**Q: Kya speed milega?**  
A: Jitni donor ki internet speed hai, utni hi. WebSocket relay thoda overhead add karta hai.

**Q: Kya yeh secure hai?**  
A: Traffic **encrypted nahi** hai (raw TCP tunnel). Sensitive kaam ke liye VPN use karo.

**Q: Doosra kya dekh sakta hai?**  
A: Donor dekh sakta hai ki consumer kis host:port se connect ho raha hai (sirf IP/path). Content nahi dekh sakta (HTTPS encrypts).

**Q: Mobile par chalega?**  
A: Python app hai — Termux (Android) ya Python iOS apps par chal sakta hai.
