# frozen_string_literal: true

require "rubyx"

# Bridge between Ruby/Falcon and Python/pipecat via rubyx.
#
# Handles Python environment initialization, pipeline lifecycle,
# and bidirectional audio streaming through asyncio.Queues.
#
# Architecture:
#   Browser <--WebSocket--> Falcon App (Ruby)
#                              |
#                         PipecatBridge::Session
#                              |
#                         Rubyx (Ruby-to-Python FFI)
#                              |
#                         falcon_transport.py (Python)
#                              |
#                         Pipecat Pipeline (STT -> LLM -> TTS)
module PipecatBridge
  class << self
    def initialized?
      @initialized ||= false
    end

    # Initialize the Python environment and install pipecat dependencies.
    # Call once at server startup.
    #
    # @param pyproject_path [String] path to pyproject.toml with Python deps
    def init(pyproject_path: "pyproject.toml")
      return if initialized?

      puts "[PipecatBridge] Initializing Python environment via rubyx..."
      puts "[PipecatBridge] This may take a moment on first run (installing Python deps)..."

      Rubyx.uv_init(pyproject_path)

      # Add our python/ directory to sys.path so falcon_transport is importable
      python_dir = File.expand_path("../python", __dir__)
      Rubyx.eval("import sys; sys.path.insert(0, path)", path: python_dir)

      # Verify pipecat is importable
      Rubyx.eval("import pipecat; print(f'[PipecatBridge] pipecat {pipecat.__version__} loaded')")

      @initialized = true
      puts "[PipecatBridge] Python environment ready."
    rescue Rubyx::Error => e
      puts "[PipecatBridge] Failed to initialize Python environment: #{e.message}"
      raise
    end
  end

  # Represents a single voice agent session tied to one WebSocket connection.
  # Creates a pipecat pipeline on a background Python thread and provides
  # methods to push audio in and pull audio out.
  #
  # Usage:
  #   session = PipecatBridge::Session.new
  #   session.start
  #   session.push_audio(pcm_bytes)    # from WebSocket reader fiber
  #   session.each_output { |chunk| }  # from WebSocket writer fiber
  #   session.stop                     # on disconnect
  class Session
    attr_reader :ctx

    def initialize(config = {})
      @config = {
        "openai_api_key" => ENV["OPENAI_API_KEY"],
        "deepgram_api_key" => ENV["DEEPGRAM_API_KEY"],
        "cartesia_api_key" => ENV["CARTESIA_API_KEY"],
      }.merge(config)

      validate_config!

      @ctx = Rubyx.context
      @started = false
      @stopped = false
      @output_stream = nil
      @pipeline_future = nil
    end

    # Start the pipecat pipeline on a background Python thread.
    # Returns immediately -- the pipeline runs asynchronously.
    def start
      return if @started

      @started = true

      # Set up asyncio queues and import the transport module
      @ctx.eval(<<~PYTHON)
        import asyncio
        from falcon_transport import run_pipeline, output_generator

        input_queue = asyncio.Queue()
        output_queue = asyncio.Queue()
      PYTHON

      # Inject API keys and config into the context
      @ctx.eval("config = conf", conf: @config)

      # Start the pipeline on a background thread via async_await.
      # This creates a new asyncio event loop on a dedicated OS thread.
      @pipeline_future = @ctx.async_await(<<~PYTHON)
        await run_pipeline(input_queue, output_queue, config)
      PYTHON

      # Create an async generator over the output queue for streaming audio back.
      # We use nb_stream for fiber-scheduler-aware non-blocking iteration.
      output_gen = @ctx.eval("output_generator(output_queue)")
      @output_stream = Rubyx.nb_stream(output_gen)

      puts "[Session] Pipeline started."
    rescue => e
      @stopped = true
      puts "[Session] Failed to start pipeline: #{e.message}"
      raise
    end

    # Push raw PCM audio bytes into the pipeline's input queue.
    # Called from the Falcon WebSocket reader fiber.
    #
    # @param audio_bytes [String] raw 16-bit PCM audio (ASCII-8BIT encoding)
    def push_audio(audio_bytes)
      return if @stopped

      # put_nowait is non-blocking and thread-safe for our use case.
      # The pipeline's event loop will pick it up on its next iteration.
      @ctx.eval("input_queue.put_nowait(data)", data: audio_bytes)
    rescue => e
      puts "[Session] Error pushing audio: #{e.message}" unless @stopped
    end

    # Iterate over output audio chunks from the pipeline.
    # Each chunk is raw PCM bytes (String with ASCII-8BIT encoding).
    # Blocks (fiber-aware) until audio is available.
    #
    # @yield [String] raw PCM audio chunk
    def each_output(&block)
      return unless @output_stream

      @output_stream.each(&block)
    rescue StopIteration
      # Normal end of stream
    rescue => e
      puts "[Session] Output stream ended: #{e.message}" unless @stopped
    end

    # Signal the pipeline to shut down gracefully.
    def stop
      return if @stopped

      @stopped = true

      # Send sentinel to input queue to trigger pipeline shutdown
      begin
        @ctx.eval("input_queue.put_nowait(None)")
      rescue => e
        puts "[Session] Error signaling stop: #{e.message}"
      end

      # Wait for pipeline to finish (with timeout)
      if @pipeline_future
        begin
          @pipeline_future.await
        rescue => e
          puts "[Session] Pipeline shutdown: #{e.message}"
        end
      end

      puts "[Session] Session stopped."
    end

    # @return [Boolean] true if the session has been stopped
    def stopped?
      @stopped
    end

    private

    def validate_config!
      missing = []
      missing << "OPENAI_API_KEY" if @config["openai_api_key"].nil? || @config["openai_api_key"].empty?
      missing << "DEEPGRAM_API_KEY" if @config["deepgram_api_key"].nil? || @config["deepgram_api_key"].empty?
      missing << "CARTESIA_API_KEY" if @config["cartesia_api_key"].nil? || @config["cartesia_api_key"].empty?

      unless missing.empty?
        raise ArgumentError,
              "Missing required API keys: #{missing.join(', ')}. " \
              "Set them in your .env file or pass them in the config hash."
      end
    end
  end
end
