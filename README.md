# Tomato Live — Intelligent Delivery Orchestration Engine

**Correct by construction. Intelligent by design. Proven under load.**

Order dispatch and live tracking backend for India AI Open 2026 (Round 2, Software Engineer — Backend).

> Status: **Phase 0 — project skeleton in progress.**

## Architecture in one paragraph
A FastAPI API plus a queue-driven dispatch worker. PostgreSQL 16 is the source of truth for every invariant
(order state machine, rider capacity, single assignment) and hosts the durable job queue. Redis 7 stores live
rider positions (GEO) and Pub/Sub nudges for SSE tracking; nothing correctness-critical depends on it.
Dispatch never runs inside an HTTP request.

## Zero-cost deployment
Runs entirely on free tiers: Oracle Cloud Always Free VM (preferred) or Koyeb + Neon + Upstash (fallback).
AI support uses genuine LLM tool calling on free API tiers (Gemini, with Groq as secondary).

## AI assistance
This project is built with AI assistance (Claude) for design review, mentoring and code suggestions.
All code is written, run, tested and committed by the author, who is responsible for every decision.