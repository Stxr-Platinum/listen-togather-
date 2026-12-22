---
title: Demo Listen Together
emoji: 🎵
colorFrom: blue
colorTo: purple
sdk: docker
app_port: 7860
pinned: false
---

# Demo Listen Together Server

WebSocket server for the `demo` Android app (`com.vibevault.app`) Listen Together feature.

- WebSocket endpoint: `/` (text JSON frames only)
- Health check endpoint: `GET /healthz` → `200 ok`
- Default port: `process.env.PORT || 7860`

## Local Run

```bash
npm install
npm start
```

Run the integration test:

```bash
npm test
```

## Deploy to Render

1. Push this folder (or repo) to GitHub.
2. In Render, choose **New → Blueprint** (or **Web Service**) and point it to `render.yaml` / `demo-listen-together`.
3. Keep `numInstances: 1` (rooms live in memory).
4. Once live, copy your `wss://<service-name>.onrender.com` URL.

## Deploy to Hugging Face Spaces

1. Create a new Space on Hugging Face with **Docker** SDK (`sdk: docker`, `app_port: 7860`).
2. Push the contents of `demo-listen-together/` (`Dockerfile`, `package.json`, `server.js`, `README.md`) to the Space repository.
3. Once built and running, use `wss://<your-space-subdomain>.hf.space` as the WebSocket URL.
