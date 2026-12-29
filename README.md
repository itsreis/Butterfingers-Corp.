# Butterfingers Co. — Servidor Relay de Salas (Código de 4 Letras)

Este servidor WebSocket leve (100% Python 3 stdlib, **zero dependências** de `pip`) permite que os jogadores criem e entrem em salas co-op usando apenas um **código de 4 letras** (ex.: `K7P2`), sem precisar de IP local nem de abrir portas no router.

Inclui também um endpoint HTTP `GET /health` (devolve `200 OK`) compatível com Fly.io, Render, Railway e qualquer VPS.

---

## 1. Correr Localmente (Teste Rápido)

```bash
python3 server.py --port 8765
```

No jogo, em **MULTIPLAYER CO-OP**:
- Deixa o servidor relay em `ws://127.0.0.1:8765`
- Clica em **CRIAR SALA ONLINE (CÓDIGO)** → aparece `SALA: XXXX` no canto superior esquerdo
- Os amigos clicam em **ENTRAR COM CÓDIGO**, escrevem as 4 letras e entram logo.

---

## 2. Publicar Online (Grátis / Barato com `wss://`)

### Opção A — Render.com
1. Faz upload desta pasta `relay_server/` para um repositório Git.
2. Em Render.com, cria um **Web Service** (Runtime: **Docker**).
3. Health Check Path: `/health`.
4. Quando ficar online, copia o endereço e troca `https://` por `wss://` (ex.: `wss://butterfingers-relay.onrender.com`).

### Opção B — Fly.io
```bash
cd relay_server
fly launch --no-deploy
fly deploy
```
Usa o endereço gerado como `wss://teu-app.fly.dev`.

### Opção C — Railway / Qualquer VPS
- **Railway**: importa a pasta `relay_server/` com o `Dockerfile` incluído — a variável `PORT` é detetada automaticamente.
- **VPS**: corre `python3 server.py --host 0.0.0.0 --port 8765` atrás de Nginx/Caddy com TLS (`wss://`).

Cola o endereço `wss://...` uma única vez no menu **MULTIPLAYER CO-OP → SERVIDOR RELAY** do jogo; fica guardado automaticamente nas definições.
