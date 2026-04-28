#!/usr/bin/env ruby
# frozen_string_literal: true

# 03_voice_agent.rb -- Full voice agent with Falcon WebSocket server
#
# Equivalent to pipecat's examples/getting-started/06-voice-agent.py
# This is the main proof-of-concept: a real-time conversational voice agent
# running on a Ruby Falcon server, using Rubyx to bridge to Python pipecat.
#
# Architecture:
#   Browser (mic/speaker) <--WebSocket--> Falcon (Ruby) <--Rubyx--> Pipecat (Python)
#                                                                     |
#                                                          STT (Deepgram)
#                                                          LLM (OpenAI)
#                                                          TTS (Cartesia)
#
# Usage:
#   falcon serve --bind http://localhost:9292
#
#   Then open http://localhost:9292 in your browser and click "Start".
#
# This file documents what the main config.ru + lib/ files do.
# The actual server is started via `falcon serve` which loads config.ru.

puts <<~INFO
  ============================================
  Ruby Pipecat Voice Agent
  ============================================

  This example runs as a Falcon web server.
  Start it with:

    falcon serve --bind http://localhost:9292

  Then open http://localhost:9292 in your browser.

  The architecture:

    1. Falcon (Ruby) serves the web UI and handles WebSocket connections
    2. Each WebSocket connection creates a PipecatBridge::Session
    3. The session uses Rubyx to run a pipecat pipeline in Python:
       - QueueInputTransport:  Ruby pushes mic audio into asyncio.Queue
       - Deepgram STT:         Converts speech to text
       - LLM Context Aggregator: Manages conversation context + VAD
       - OpenAI LLM:           Generates conversational responses
       - Cartesia TTS:         Converts text to speech audio
       - QueueOutputTransport: Python pushes audio back to asyncio.Queue
    4. Ruby reads from the output queue via Rubyx.nb_stream (fiber-aware)
    5. Audio is sent back over the WebSocket as binary PCM frames

  Files:
    config.ru              - Falcon Rack entry point
    lib/app.rb             - Rack app with WebSocket routing
    lib/pipecat_bridge.rb  - Ruby<->Python session management
    python/falcon_transport.py - Pipecat queue-based transport + pipeline
    public/index.html      - Browser client (mic capture + audio playback)

  Required environment variables (set in .env):
    OPENAI_API_KEY
    DEEPGRAM_API_KEY
    CARTESIA_API_KEY

INFO
