# frozen_string_literal: true

require "async"
require "async/websocket/adapters/rack"
require "dotenv"
require_relative "pipecat_bridge"

Dotenv.load

# Initialize the Python/pipecat environment once at load time
PipecatBridge.init

# Falcon Rack application.
#
# Routes:
#   GET  /        -> serves the browser client (public/index.html)
#   WS   /ws      -> voice agent session (binary PCM audio in/out)
#   GET  /health  -> health check
#   GET  /*       -> static files from public/
class App
  PUBLIC_DIR = File.expand_path("../public", __dir__)

  def call(env)
    path = env["PATH_INFO"]

    case path
    when "/ws"
      handle_websocket(env)
    when "/health"
      [200, { "content-type" => "application/json" }, ['{"status":"ok"}']]
    when "/", "/index.html"
      serve_file("index.html", "text/html")
    else
      # Try to serve static files from public/
      filename = path.sub(%r{^/}, "")
      filepath = File.join(PUBLIC_DIR, filename)
      if File.exist?(filepath) && !File.directory?(filepath)
        content_type = guess_content_type(filename)
        serve_file(filename, content_type)
      else
        [404, { "content-type" => "text/plain" }, ["Not Found"]]
      end
    end
  end

  private

  def handle_websocket(env)
    response = Async::WebSocket::Adapters::Rack.open(env) do |connection|
      puts "[App] WebSocket client connected"

      session = PipecatBridge::Session.new
      session.start

      # Two concurrent fibers:
      # 1. Read audio from WebSocket -> push into pipecat pipeline
      # 2. Read audio from pipecat pipeline -> send over WebSocket
      Async do |task|
        # Writer fiber: stream pipecat output audio back to the browser
        writer = task.async do
          session.each_output do |audio_chunk|
            next if session.stopped?

            # audio_chunk is raw PCM bytes (ASCII-8BIT encoding)
            # Ensure binary encoding for WebSocket binary frame
            chunk = audio_chunk.is_a?(String) ? audio_chunk : audio_chunk.to_s
            chunk = chunk.b if chunk.encoding != Encoding::ASCII_8BIT
            connection.write(chunk)
            connection.flush
          end
        rescue IOError, EOFError
          # Connection closed
        rescue => e
          puts "[App] Writer error: #{e.class}: #{e.message}"
        end

        # Reader fiber: read audio from WebSocket and push into pipecat
        begin
          while (message = connection.read)
            break if session.stopped?

            # Binary WebSocket messages contain raw PCM audio
            if message.respond_to?(:buffer)
              audio_data = message.buffer
              # Ensure binary encoding
              audio_data = audio_data.b if audio_data.encoding != Encoding::ASCII_8BIT
              session.push_audio(audio_data)
            end
          end
        rescue IOError, EOFError
          # Connection closed normally
        rescue => e
          puts "[App] Reader error: #{e.class}: #{e.message}"
        end

        # Client disconnected -- shut down the session
        puts "[App] WebSocket client disconnected"
        session.stop
        writer.stop
      end
    end

    response || [426, { "content-type" => "text/plain" }, ["WebSocket upgrade required"]]
  end

  def serve_file(filename, content_type)
    filepath = File.join(PUBLIC_DIR, filename)
    body = File.read(filepath)
    [200, { "content-type" => content_type, "content-length" => body.bytesize.to_s }, [body]]
  end

  def guess_content_type(filename)
    case File.extname(filename).downcase
    when ".html" then "text/html"
    when ".js"   then "application/javascript"
    when ".css"  then "text/css"
    when ".json" then "application/json"
    when ".png"  then "image/png"
    when ".svg"  then "image/svg+xml"
    when ".ico"  then "image/x-icon"
    when ".woff" then "font/woff"
    when ".woff2" then "font/woff2"
    else "application/octet-stream"
    end
  end
end
