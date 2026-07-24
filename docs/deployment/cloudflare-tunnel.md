# Cloudflare Tunnel Deployment

## Overview

Cloudflare Tunnel provides secure, encrypted access to your FenicDB instance without exposing ports or requiring a public IP address.

## Benefits

✅ **Zero Trust Security** - No open firewall ports  
✅ **Built-in DDoS Protection** - Cloudflare's network  
✅ **Automatic HTTPS** - Free SSL certificates  
✅ **Global CDN** - Low latency worldwide  
✅ **Private Localhost** - FenicDB binds to 127.0.0.1

---

## Prerequisites

1. Free Cloudflare account
2. Domain name (can be free from Freenom, or use Cloudflare's)
3. FenicDB running on localhost

---

## Installation

### 1. Install cloudflared

**Linux (Debian/Ubuntu)**:
```bash
wget https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64.deb
sudo dpkg -i cloudflared-linux-amd64.deb
```

**macOS**:
```bash
brew install cloudflare/cloudflare/cloudflared
```

**Verify installation**:
```bash
cloudflared --version
```

### 2. Authenticate

```bash
cloudflared tunnel login
```

This opens your browser to authorize Cloudflare access.

### 3. Create Tunnel

```bash
cloudflared tunnel create fenicdb
```

**Save the tunnel ID** shown in output!

### 4. Configure Tunnel

Create `~/.cloudflared/config.yml`:

```yaml
tunnel: YOUR_TUNNEL_ID_HERE
credentials-file: /home/youruser/.cloudflared/YOUR_TUNNEL_ID.json

ingress:
  # Dashboard (web UI)
  - hostname: fenicdb.yourdomain.com
    service: http://localhost:8081
  
  # Redis protocol (TCP over HTTP)
  - hostname: redis.yourdomain.com
    service: tcp://localhost:6379
  
  # Catch-all rule (required)
  - service: http_status:404
```

### 5. Configure DNS

```bash
cloudflared tunnel route dns fenicdb fenicdb.yourdomain.com
cloudflared tunnel route dns fenicdb redis.yourdomain.com
```

### 6. Run Tunnel

**Test run**:
```bash
cloudflared tunnel run fenicdb
```

**Install as service**:
```bash
sudo cloudflared service install
sudo systemctl start cloudflared
sudo systemctl enable cloudflared
```

---

## FenicDB Configuration

Since Cloudflare Tunnel connects to localhost, bind FenicDB securely:

```bash
export FENICDB_BIND=127.0.0.1  # Localhost only!
export FENICDB_PORT=6379
export FENICDB_DASHBOARD_MODE=true
export FENICDB_PASSWORD=your_secure_password

./fenicdb
```

---

## Access Your Database

### Dashboard (Browser)
```
https://fenicdb.yourdomain.com
```

### Redis Protocol (redis-cli)

**Via cloudflared proxy**:
```bash
cloudflared access tcp --hostname redis.yourdomain.com --url localhost:6380

# In another terminal
redis-cli -p 6380
```

**Direct connection** (if you enabled access):
```bash
redis-cli -h redis.yourdomain.com -p 443 --tls
```

---

## Security Configuration

### 1. Zero Trust Access Policy

In Cloudflare dashboard:
1. Go to **Zero Trust** → **Access** → **Applications**
2. Click **Add an application**
3. Select **Self-hosted**
4. Configure:
   - **Application domain**: `fenicdb.yourdomain.com`
   - **Session duration**: 24 hours
   - **Policy**: Allow with One-time PIN, GitHub, Google, etc.

### 2. IP Restrictions (Optional)

Add to `config.yml`:
```yaml
ingress:
  - hostname: fenicdb.yourdomain.com
    service: http://localhost:8081
    originRequest:
      httpHostHeader: localhost
      noTLSVerify: false
```

### 3. Rate Limiting

Configure in Cloudflare dashboard:
- **Security** → **WAF** → **Rate limiting rules**
- Set limits for `/login`, `/api/*` endpoints

---

## Advanced: Multi-Instance Setup

Deploy multiple FenicDB instances with one tunnel:

```yaml
ingress:
  - hostname: fenicdb-prod.yourdomain.com
    service: http://localhost:8081
  
  - hostname: fenicdb-staging.yourdomain.com
    service: http://localhost:8082
  
  - hostname: redis-prod.yourdomain.com
    service: tcp://localhost:6379
  
  - hostname: redis-staging.yourdomain.com
    service: tcp://localhost:6380
  
  - service: http_status:404
```

---

## Monitoring

### Check Tunnel Status
```bash
cloudflared tunnel info fenicdb
systemctl status cloudflared
```

### View Logs
```bash
sudo journalctl -u cloudflared -f
```

### Test Connectivity
```bash
curl https://fenicdb.yourdomain.com/health
```

---

## Troubleshooting

### Tunnel won't start
```bash
# Check config syntax
cloudflared tunnel ingress validate

# Test manually
cloudflared tunnel --config ~/.cloudflared/config.yml run fenicdb
```

### Connection timeout
- Verify FenicDB is running: `curl http://localhost:8081/health`
- Check firewall isn't blocking localhost connections
- Ensure `FENICDB_BIND=127.0.0.1` (not 0.0.0.0)

### DNS not resolving
```bash
# Verify DNS records
dig fenicdb.yourdomain.com

# Re-route if needed
cloudflared tunnel route dns fenicdb fenicdb.yourdomain.com
```

---

## Cost

**Free tier**:
- ✅ Unlimited bandwidth
- ✅ Unlimited tunnels
- ✅ DDoS protection
- ✅ Basic analytics

**Paid features** (optional):
- Advanced security rules
- Enhanced analytics
- SLA guarantees

---

## Production Checklist

- [ ] Tunnel installed as systemd service
- [ ] FenicDB bound to `127.0.0.1`
- [ ] Strong `FENICDB_PASSWORD` set
- [ ] Zero Trust policy configured
- [ ] Rate limiting enabled
- [ ] Dashboard accessible via HTTPS
- [ ] Health checks passing
- [ ] Logs monitored
- [ ] Backup strategy in place

---

## Example Production Setup

**FenicDB (systemd)**:
```bash
sudo systemctl start fenicdb  # Runs on localhost:6379, :8081
```

**Cloudflare Tunnel (systemd)**:
```bash
sudo systemctl start cloudflared  # Exposes via tunnel
```

**Access**:
- Dashboard: `https://fenicdb.yourdomain.com` (password protected)
- Redis: Via `cloudflared access tcp` (Zero Trust auth)

**Result**: Fully encrypted, globally accessible, no firewall changes needed! 🚀
