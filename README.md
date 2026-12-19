# DeepSeek Web API Gateway

Flask/FastAPI-style gateway that serves chat completions through managed browser sessions with account rotation and concurrency scaling.

## Features
- Account rotation and scaling
- Prompt framing and response parsing
- Simple REST API

## Tech stack
Python, Playwright

## Setup
```bash
pip install -r requirements.txt   # if present
cp .env.example .env              # then fill in your own values
```

> All credentials, user data and session files are intentionally excluded. Configure everything through environment variables.
